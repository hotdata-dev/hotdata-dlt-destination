"""``JobClientBase`` destination for Hotdata instant databases.

Implements dlt's complete destination contract: nested/child tables, dlt
internal columns, schema versioning, load tracking, and pipeline state sync
(``WithStateSync``) so incremental sources can restore their state from the
instant database. Backed by the shared ``hotdata_framework`` client.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from types import TracebackType
from typing import TYPE_CHECKING, Any

from dlt.common import logger
from dlt.common.configuration.container import Container
from dlt.common.configuration.exceptions import ContextDefaultCannotBeCreated
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.destination.client import (
    JobClientBase,
    PreparedTableSchema,
    RunnableLoadJob,
    StateInfo,
    StorageSchemaInfo,
    WithStateSync,
)
from dlt.common.destination.exceptions import (
    DestinationTerminalException,
    DestinationTransientException,
)
from dlt.common.schema import Schema, TSchemaTables
from dlt.common.schema.typing import (
    LOADS_TABLE_NAME,
    PIPELINE_STATE_TABLE_NAME,
    VERSION_TABLE_NAME,
    TTableSchema,
)
from dlt.common.storages.exceptions import CurrentLoadPackageStateNotAvailable
from dlt.common.storages.load_package import (
    LoadPackageStateInjectableContext,
    ParsedLoadJobFileName,
    commit_load_package_state,
    destination_state,
)
from dlt.destinations.sql_client import SqlClientBase, WithSqlClient

from hotdata_dlt_destination.column_types import arrow_types, find_refusals, listed_type
from hotdata_dlt_destination.configuration import (
    HotdataClientConfiguration,
    validate_credentials,
)
from hotdata_dlt_destination.contracts import TableContract
from hotdata_dlt_destination.errors import (
    UNDEFINED_RELATION_MARKERS,
    HotdataTerminalError,
    HotdataTransientError,
)
from hotdata_dlt_destination.escape import quote_hotdata_string
from hotdata_dlt_destination.hotdata_client import HotdataClient
from hotdata_dlt_destination.layout import (
    LayoutError,
    declares_layout,
    missing_layout_columns,
    resolve_partition_by,
    resolve_sorted_by,
)
from hotdata_dlt_destination.merge import (
    combine_tables,
    resolve_hard_delete_column,
    resolve_merge_strategy,
    resolve_primary_key,
    resolve_write_disposition,
    split_hard_delete_file,
)
from hotdata_dlt_destination.parquet import (
    open_parquet,
    read_whole_file,
    write_table_parquet,
)

if TYPE_CHECKING:
    from hotdata_dlt_destination.sql_client import HotdataSqlClient

_INTERNAL_TABLE_NAMES = frozenset({VERSION_TABLE_NAME, LOADS_TABLE_NAME, PIPELINE_STATE_TABLE_NAME})


def _is_internal_table(table_name: str) -> bool:
    return table_name in _INTERNAL_TABLE_NAMES or table_name.startswith("_dlt_")


def _declared_tables(*, contract: TableContract, declared_tables: list[str] | None) -> list[str]:
    normalized = TableContract.declared_table_names(
        database_name=contract.database_name,
        schema=contract.schema,
        table_names=declared_tables or [],
    )
    return sorted({*normalized, contract.table_name, *_INTERNAL_TABLE_NAMES})


def _table_layouts(
    *, schema: Schema, database_name: str, schema_name: str
) -> tuple[dict[str, list], dict[str, list]]:
    """Managed-table-name -> (partition keys, sort keys), from each dlt table.

    Mirrors _table_keys. Resolved for every table rather than only the one being
    loaded, because a layout can only be set when the table is CREATED and
    initialize_storage is where creation happens.
    """
    partition_by: dict[str, list] = {}
    sorted_by: dict[str, list] = {}
    for name, table_schema in schema.tables.items():
        if _is_internal_table(name):
            continue
        parts = resolve_partition_by(table_schema)
        sorts = resolve_sorted_by(table_schema)
        if not parts and not sorts:
            continue
        managed = TableContract.from_table_schema(
            table_schema, database_name=database_name, schema=schema_name
        ).table_name
        if parts:
            partition_by[managed] = parts
        if sorts:
            sorted_by[managed] = sorts
    return partition_by, sorted_by


def _table_keys(*, schema: Schema, database_name: str, schema_name: str) -> dict[str, list[str]]:
    """Managed-table-name -> key columns, from each dlt table's primary_key."""
    keys: dict[str, list[str]] = {}
    for name, table_schema in schema.tables.items():
        if _is_internal_table(name):
            continue
        primary_key = resolve_primary_key(table_schema)
        if not primary_key:
            continue
        managed = TableContract.from_table_schema(
            table_schema, database_name=database_name, schema=schema_name
        ).table_name
        keys[managed] = primary_key
    return keys


def _is_missing_key_error(exc: Exception) -> bool:
    # No typed error crosses the HTTP boundary, so match the server's phrase.
    return "no declared key" in str(exc).lower()


def _sql_literal(value: str) -> str:
    """A standard single-quoted SQL string literal.

    Deliberately not ``capabilities.escape_literal``: that one is Postgres's and
    emits the ``E'...'`` form, which this engine's parser rejects outright --
    "Expected: an expression, found: E'...'". No test double catches that,
    because datafusion-python accepts ``E'...'`` where the server does not, so
    the escaping has to be right by construction here.

    Strict about `str` on purpose: every call site passes a schema name, version
    hash or pipeline name, and a silent ``str()`` of something else is how a
    literal stops being escaped. The general-purpose form lives in escape.py and
    backs the destination capability.
    """
    if not isinstance(value, str):
        raise TypeError(f"SQL literal must be a str, got {type(value).__name__}")
    return quote_hotdata_string(value)


def _is_missing_storage(exc: Exception) -> bool:
    """Is this "there is nothing to read yet" rather than a query we got wrong?

    Two ways storage can legitimately not be there on an early read: no instant
    database has been resolved (the auto-create path reads during sync, before
    the first load creates it), which surfaces as a mapped ``KeyError``; and the
    table itself not being declared yet.

    The distinction is load-bearing for the internal-table reads below. Every
    other failure must surface: a query this code got wrong would otherwise read
    as "no rows", and the guard that keeps `_dlt_version` from growing on every
    load would silently stop guarding.
    """
    message = str(exc).lower()
    node: BaseException | None = exc
    while node is not None:
        if isinstance(node, KeyError):
            return True
        message += " " + str(node).lower()
        node = node.__cause__
    return any(marker in message for marker in UNDEFINED_RELATION_MARKERS)


@contextmanager
def _hotdata_api(config: HotdataClientConfiguration) -> Iterator[HotdataClient]:
    validate_credentials(config)
    api = HotdataClient(
        api_key=config.credentials.api_key,
        workspace_id=config.workspace_id,
        api_base_url=config.api_base_url,
        max_retries=config.max_retries,
        retry_backoff_seconds=config.retry_backoff_seconds,
    )
    # Share the run's resolved-database cache across every short-lived client.
    api.bind_run_cache(config)
    try:
        yield api
    finally:
        api.close()


@contextmanager
def _temp_parquet() -> Iterator[str]:
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as fh:
        path = fh.name
    try:
        yield path
    finally:
        with contextlib.suppress(OSError):
            os.unlink(path)


def _truncate_table(
    api: HotdataClient,
    config: HotdataClientConfiguration,
    table_name: str,
    arrow_schema: Any,
) -> None:
    """Empty a managed table via a zero-row replace load.

    This is the only truncate the API offers: the delete-table endpoint
    TOMBSTONES the table — it disappears from listings but can never be
    re-declared (add returns 409) or loaded (404 "was it deleted?"), so
    delete + re-add is not usable. A replace load of an empty parquet with
    the table's schema empties the contents in place and leaves the table
    ready for appends.
    """
    with _temp_parquet() as parquet_path:
        write_table_parquet(arrow_schema.empty_table(), parquet_path)
        upload_id = api.upload_parquet(parquet_path)
        api.load_managed_table(
            table_name,
            schema=config.schema,
            upload_id=upload_id,
            mode="replace",
        )


def _upload_table(
    api: HotdataClient,
    config: HotdataClientConfiguration,
    table_name: str,
    rows: list[dict[str, Any]],
    *,
    mode: str = "append",
    key: list[str] | None = None,
) -> None:
    """Write rows to a parquet file and upload them to the managed table.

    `append` is the default because the bookkeeping tables only ever gain rows.
    It is retry-safe here: the upload is staged once, above the load, so a
    retried load re-sends the same upload id and the server replays its receipt
    instead of appending twice (hotdata-framework >= 0.13).
    """
    from dlt.common.libs.pyarrow import pyarrow

    arrow_table = pyarrow.Table.from_pylist(rows)
    with _temp_parquet() as parquet_path:
        write_table_parquet(arrow_table, parquet_path)
        upload_id = api.upload_parquet(parquet_path)
        api.load_managed_table(
            table_name,
            schema=config.schema,
            upload_id=upload_id,
            mode=mode,
            key=key,
        )


# Where the load package remembers the tables it emptied, so that a resumed load
# still knows.
_EMPTIED_TABLES_KEY = "hotdata_emptied_tables"

_TYPE_REFUSAL = re.compile(r"column '(.+?)' can't change type from (.+?) to (.+?) automatically")
_UNCHANGED_CLAIM = re.compile(r"\s*The existing data is unchanged[^.]*\.")


def _emptied_tables() -> list[str]:
    """Tables this load package emptied, on this attempt or an earlier one."""
    try:
        return list(destination_state().get(_EMPTIED_TABLES_KEY, []))
    except CurrentLoadPackageStateNotAvailable:
        return []


def _set_emptied_tables(tables: Iterable[str]) -> None:
    # Outside a load package (a client driven directly) there is nowhere to keep it.
    with contextlib.suppress(CurrentLoadPackageStateNotAvailable):
        destination_state()[_EMPTIED_TABLES_KEY] = sorted(set(tables))
        commit_load_package_state()


def _emptied_note(tables: Iterable[str]) -> str:
    return (
        "This load had already emptied tables to replace them, and these may be empty or"
        f" incomplete: {', '.join(sorted(tables))}."
    )


def _is_type_refusal(exc: Exception) -> bool:
    return _TYPE_REFUSAL.search(str(exc)) is not None


def _terminal_error(exc: Exception, table_name: str) -> DestinationTerminalException:
    """The error for a refused load, true to what the load did before it.

    The service describes the one request it refused, so its "existing data is
    unchanged" is wrong once this load has emptied a table.
    """
    emptied = _emptied_tables()
    if not emptied:
        return DestinationTerminalException(str(exc))
    if match := _TYPE_REFUSAL.search(str(exc)):
        cause = f"column {match[1]!r} can't change type from {match[2]} to {match[3]}."
    else:
        cause = _UNCHANGED_CLAIM.sub("", str(exc))
    return DestinationTerminalException(f"table {table_name!r}: {cause} {_emptied_note(emptied)}")


def _package_file_types() -> dict[str, list[dict[str, str | None]]]:
    """dlt table name -> the column types of each parquet file waiting to be loaded."""
    try:
        package = Container()[LoadPackageStateInjectableContext]
    except ContextDefaultCannotBeCreated:
        return {}
    packages, load_id = package.storage, package.load_id
    found: dict[str, list[dict[str, str | None]]] = {}
    for file in packages.list_new_jobs(load_id):
        job = ParsedLoadJobFileName.parse(file)
        if job.file_format != "parquet" or _is_internal_table(job.table_name):
            continue
        path = packages.storage.make_full_path(
            packages.get_new_job_file_path(load_id, os.path.basename(file))
        )
        with open_parquet(path) as footer:
            found.setdefault(job.table_name, []).append(arrow_types(footer.schema_arrow))
    return found


class HotdataLoadJob(RunnableLoadJob):
    def __init__(
        self,
        file_path: str,
        config: HotdataClientConfiguration,
        table_schema: TTableSchema,
    ) -> None:
        super().__init__(file_path)
        self._config = config
        self._table_schema = table_schema

    def run(self) -> None:
        contract = TableContract.from_table_schema(
            self._table_schema,
            database_name=self._config.database_name,
            schema=self._config.schema,
        )
        disposition = resolve_write_disposition(self._table_schema, self._config.write_disposition)
        primary_key = resolve_primary_key(self._table_schema)
        # merge strategy is separate from write_disposition; insert-only must not
        # update existing rows, so keep it off the native upsert path.
        strategy = resolve_merge_strategy(self._table_schema) if disposition == "merge" else None
        is_insert_only = strategy == "insert-only"

        # Only the footer is read here. The native paths upload dlt's file as it
        # is, so the job's memory does not grow with the file: a load file can
        # decode to more than the machine holds.
        with open_parquet(self._file_path) as footer:
            file_schema = footer.schema_arrow
            num_rows = footer.metadata.num_rows
        column_names = file_schema.names
        logger.info(
            "load: %s <- %s (%s rows)",
            contract.table_name,
            os.path.basename(self._file_path),
            f"{num_rows:,}",
        )

        # dlt marks rows to remove (rather than upsert) via a hard_delete column.
        hard_delete_column = resolve_hard_delete_column(self._table_schema)
        if hard_delete_column is not None and hard_delete_column not in column_names:
            hard_delete_column = None
        if hard_delete_column is not None and primary_key and hard_delete_column in primary_key:
            # A key column can't double as the delete flag — the delete would then
            # project the flag itself as the key. Fail fast rather than corrupt it.
            raise DestinationTerminalException(
                f"hard_delete column {hard_delete_column!r} cannot also be a primary key column"
            )

        # Declare every table's key (mirrors initialize_storage). `_schema` is
        # set by the loader before run(); fall back to just this table if not.
        schema = getattr(self, "_schema", None)
        if schema is not None:
            keys = _table_keys(
                schema=schema,
                database_name=self._config.database_name,
                schema_name=self._config.schema,
            )
        else:
            keys = {contract.table_name: primary_key} if primary_key else {}

        def _load_file(api: HotdataClient, parquet_path: str, mode: str) -> None:
            upload_id = api.upload_parquet(parquet_path)
            api.load_managed_table(
                contract.table_name,
                schema=contract.schema,
                upload_id=upload_id,
                mode=mode,
                # Send the resolved key per-load so keyed modes match on it
                # even if the table wasn't declared with a key (the server
                # ignores it for replace/append). The create-time declaration
                # is still kept (see ensure_managed_database) for future
                # key-clustering/pruning.
                key=primary_key,
            )

        def _apply(api: HotdataClient, upload_table, mode: str) -> None:
            with _temp_parquet() as parquet_path:
                write_table_parquet(upload_table, parquet_path)
                _load_file(api, parquet_path, mode)

        def _load_source(api: HotdataClient, mode: str) -> None:
            if num_rows == 0:
                # dlt writes an empty file with no row groups. Send what this
                # destination always has for zero rows: one empty row group.
                _apply(api, file_schema.empty_table(), mode)
            else:
                _load_file(api, self._file_path, mode)

        def _combine_and_replace(
            api: HotdataClient, combine_disposition: str, *, apply_hard_delete: bool = False
        ) -> None:
            # Holds the existing table and this file in memory together, so it
            # does not scale with either. Only keyless merge, insert-only and
            # tables without a server-side key come here.
            logger.warning(
                "load: %s uses a client-side %s: the whole table and this file are"
                " read into memory",
                contract.table_name,
                combine_disposition,
            )
            existing = api.fetch_table(
                schema=contract.schema,
                table=contract.table_name,
            )
            combined = combine_tables(
                disposition=combine_disposition,
                existing=existing,
                incoming=read_whole_file(self._file_path),
                primary_key=primary_key,
                fallback_key="_dlt_id",
                hard_delete_column=hard_delete_column if apply_hard_delete else None,
            )
            _apply(api, combined, "replace")

        def _upsert_and_delete(api: HotdataClient, key: list[str]) -> None:
            # Split the file a batch at a time: upsert the live rows, then delete
            # the flagged rows by key (the delete file carries key columns only).
            # NB: two separate loads, not atomic — a terminal failure between
            # them can leave a partial state.
            with (
                open_parquet(self._file_path) as source,
                _temp_parquet() as live_path,
                _temp_parquet() as delete_path,
            ):
                live, deleted = split_hard_delete_file(
                    source,
                    column=hard_delete_column,
                    key=key,
                    live_path=live_path,
                    delete_path=delete_path,
                )
                if live:
                    # With nothing flagged the live rows are the whole file.
                    _load_file(api, live_path if deleted else self._file_path, "upsert")
                    if deleted:
                        _load_file(api, delete_path, "delete")
                elif not api.table_is_loaded(schema=contract.schema, table=contract.table_name):
                    # Nothing live and a never-loaded table: there is nothing to
                    # delete, and a delete there fails. A zero-row replace gives
                    # the table its first load, empty.
                    _apply(api, file_schema.empty_table(), "replace")
                elif deleted:
                    _load_file(api, delete_path, "delete")

        try:
            with _hotdata_api(self._config) as api:
                api.ensure_managed_database(
                    schema=contract.schema,
                    tables=_declared_tables(
                        contract=contract,
                        declared_tables=list(self._config.declared_tables or []),
                    ),
                    keys=keys,
                    create_if_missing=self._config.create_database_if_missing,
                )

                # Native paths (no read-modify-write): append/replace both load
                # with mode="append" — replace tables were emptied once at
                # package init (initialize_storage truncate), so appending keeps
                # every file of a multi-file table. Keyed merge -> upsert.
                # Keyless merge or insert-only fall back to a client-side
                # combine + replace.
                if disposition in ("append", "replace"):
                    _load_source(api, "append")
                elif disposition in ("merge", "upsert") and primary_key and not is_insert_only:
                    try:
                        if hard_delete_column is None:
                            _load_source(api, "upsert")
                        else:
                            _upsert_and_delete(api, primary_key)
                    except HotdataTerminalError as exc:
                        # Pre-key-support tables reject upsert/delete (no declared
                        # key) -> fall back to the combine + replace path.
                        if not _is_missing_key_error(exc):
                            raise
                        _combine_and_replace(api, "merge", apply_hard_delete=True)
                else:
                    # Keyless merge / insert-only: combine client-side, dropping any
                    # hard-delete-flagged rows so a tombstone never lands as live data.
                    _combine_and_replace(
                        api,
                        "insert-only" if is_insert_only else disposition,
                        apply_hard_delete=hard_delete_column is not None,
                    )
        except HotdataTerminalError as exc:
            error = _terminal_error(exc, contract.table_name)
            # A reworded error replaces the service's text, so don't chain it.
            raise error from (exc if str(error) == str(exc) else None)
        except HotdataTransientError as exc:
            raise DestinationTransientException(str(exc)) from exc
        except ValueError as exc:
            # e.g. a null value in a key column surfaced by the client-side combine,
            # or a key column missing from the load file.
            raise DestinationTerminalException(str(exc)) from exc

    def failed_message(self) -> str:
        # dlt reports the traceback, which ends with the cause. Lead with the
        # cause so that a reader who gets a shortened message still sees it.
        message = super().failed_message()
        cause = self.exception()
        if cause is None or message is None or message.startswith(str(cause)):
            return message
        return f"{cause}\n{message}"


class HotdataJobClient(JobClientBase, WithStateSync, WithSqlClient):
    """dlt job client for the Hotdata instant-database destination."""

    def __init__(
        self,
        schema: Schema,
        config: HotdataClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        super().__init__(schema, config, capabilities)
        self.config: HotdataClientConfiguration = config
        self._sql_client: HotdataSqlClient | None = None

    @property
    def sql_client_class(self) -> type[SqlClientBase]:
        from hotdata_dlt_destination.sql_client import HotdataSqlClient

        return HotdataSqlClient

    @property
    def sql_client(self) -> HotdataSqlClient:
        # Advertised via WithSqlClient so dlt's dataset read API
        # (`pipeline.dataset()`) can query loaded data. Addressing mirrors the
        # write path (instant database_name + fixed schema), so reads return
        # what writes wrote.
        from hotdata_dlt_destination.sql_client import HotdataSqlClient

        if self._sql_client is None:
            self._sql_client = HotdataSqlClient(
                self.config.database_id or self.config.database_name,
                self.config.schema,
                self.capabilities,
                self.config,
            )
        return self._sql_client

    def initialize_storage(self, truncate_tables: Iterable[str] = None) -> None:
        internal = [
            self.schema.version_table_name,
            self.schema.loads_table_name,
            self.schema.state_table_name,
        ]
        user = list(self.config.declared_tables or [])
        # dlt schema table name -> managed table name
        managed_names = {
            name: TableContract.from_table_schema(
                table_schema,
                database_name=self.config.database_name,
                schema=self.config.schema,
            ).table_name
            for name, table_schema in self.schema.tables.items()
            if not _is_internal_table(name)
        }
        all_tables = sorted(set(internal + user + list(managed_names.values())))
        keys = _table_keys(
            schema=self.schema,
            database_name=self.config.database_name,
            schema_name=self.config.schema,
        )
        # A hint the parsers reject raises LayoutError, which subclasses ValueError
        # rather than DestinationTerminalException -- so without this it escapes the
        # load step unclassified. Reachable whenever a hint was persisted or
        # hand-written (an exported schema is editable by design), where the adapter
        # is not there to validate at definition time.
        try:
            partition_by, sorted_by = _table_layouts(
                schema=self.schema,
                database_name=self.config.database_name,
                schema_name=self.config.schema,
            )
        except LayoutError as exc:
            raise DestinationTerminalException(str(exc)) from exc

        try:
            with _hotdata_api(self.config) as api:
                api.ensure_managed_database(
                    schema=self.config.schema,
                    tables=all_tables,
                    keys=keys,
                    partition_by=partition_by,
                    sorted_by=sorted_by,
                    create_if_missing=self.config.create_database_if_missing,
                )
                # The FIRST load into a layout-declaring table must be `replace`:
                # establishing the layout takes several server-side commits, and
                # replace is what makes that sequence retry-safe. Our append path
                # loads with mode="append", so without a seed here a partitioned
                # append table is refused outright — turning a working pipeline
                # into a hard failure, which is worse than the missing feature.
                #
                # Only tables this run CREATED are seeded. The seed is a zero-row
                # replace, so seeding a table that already holds data would empty
                # it. Tables dlt already asked us to truncate are skipped — they
                # get the same replace below anyway.
                seed = sorted(
                    set(api.newly_declared)
                    - {managed_names.get(n, n) for n in (truncate_tables or ())}
                )
                # Truncate-and-insert replace: dlt passes the replace-disposition
                # tables that have jobs in this package, exactly once per package
                # (gated by begin_schema_update), before any load job runs.
                # Emptying them here lets every file job load with mode="append",
                # so tables split across multiple parquet files keep all files —
                # a per-file "replace" would leave only the last file's rows.
                from dlt.common.libs.pyarrow import columns_to_arrow
                from dlt.common.time import get_context_timezone_name

                # Seeded tables go through the same path as truncated ones: a
                # zero-row replace is exactly what both need, and keeping one loop
                # means the seed cannot drift from the truncate behaviour.
                dlt_names_to_seed = {
                    n for n, managed in managed_names.items() if managed in seed
                }
                to_empty: dict[str, Any] = {}
                for name in sorted(set(truncate_tables or ()) | dlt_names_to_seed):
                    if _is_internal_table(name) or name not in self.schema.tables:
                        continue
                    # Only seed a NEW table that actually declares a layout: a table
                    # with no layout has no first-load-must-be-replace constraint to
                    # satisfy. `seed` above already excludes every truncate target,
                    # so membership in dlt_names_to_seed is by itself the "seeded,
                    # not truncated" test.
                    if name in dlt_names_to_seed and not declares_layout(
                        self.schema.tables[name]
                    ):
                        continue
                    columns = {
                        col: spec
                        for col, spec in self.schema.tables[name]["columns"].items()
                        if spec.get("data_type")
                    }
                    if not columns:
                        # No complete columns -> nothing was ever loaded and a
                        # zero-column parquet is unwritable; nothing to empty.
                        continue
                    # The timezone dlt's own parquet writer uses, so the seeded
                    # schema matches the files the loads bring.
                    to_empty[name] = columns_to_arrow(
                        columns, self.capabilities, get_context_timezone_name()
                    )
                # Seeds are new and hold nothing, so they need no check of their own.
                if to_empty.keys() - dlt_names_to_seed:
                    self._check_column_types(api, to_empty, managed_names)
                for name, arrow_schema in to_empty.items():
                    self._empty_table(
                        api, managed_names[name], arrow_schema, seed=name in dlt_names_to_seed
                    )
        except HotdataTerminalError as exc:
            raise DestinationTerminalException(str(exc)) from exc

    def _check_column_types(
        self, api: HotdataClient, to_empty: dict[str, Any], managed_names: dict[str, str]
    ) -> None:
        """Stop a load the service would refuse for a column type, before it empties a table.

        Emptying is one request per table and each file is appended on its own, so
        a refusal part way leaves the tables before it empty. Append tables in the
        same load are checked as well, because their refusal ends the load too.
        Merge tables are not: the service converts those to the stored types.

        If the stored types cannot be read, the load goes on and the service
        decides, as for any type this check does not know.
        """
        try:
            stored = {
                table: {column: listed_type(name) for column, name in columns.items()}
                for table, columns in api.stored_column_types(schema=self.config.schema).items()
            }
        except (HotdataTerminalError, HotdataTransientError) as exc:
            logger.warning(
                "hotdata: could not read the stored column types, so this replace load"
                " starts without checking them: %s",
                exc,
            )
            stored = {}
        refusals = find_refusals(
            stored=stored,
            emptied_as={managed_names[name]: arrow_types(s) for name, s in to_empty.items()},
            files={
                managed_names[name]: types
                for name, types in _package_file_types().items()
                if name in managed_names
                and resolve_write_disposition(
                    self.prepare_load_table(name), self.config.write_disposition
                )
                in ("append", "replace")
            },
        )
        if not refusals:
            return
        emptied = _emptied_tables()
        raise DestinationTerminalException(
            f"{'; '.join(refusals)}. "
            + (_emptied_note(emptied) if emptied else "No table data was changed by this load.")
        )

    def _empty_table(
        self, api: HotdataClient, table_name: str, arrow_schema: Any, *, seed: bool
    ) -> None:
        before = _emptied_tables()
        if not seed:
            # Recorded first: if the request is lost, the table may still be empty.
            _set_emptied_tables([*before, table_name])
        try:
            _truncate_table(api, self.config, table_name, arrow_schema)
        except HotdataTerminalError as exc:
            if _is_type_refusal(exc):
                _set_emptied_tables(before)
            error = _terminal_error(exc, table_name)
            raise error from (exc if str(error) == str(exc) else None)

    def is_storage_initialized(self) -> bool:
        with _hotdata_api(self.config) as api:
            try:
                api.ensure_managed_database(
                    schema=self.config.schema,
                    tables=[],
                    create_if_missing=False,
                )
                return True
            except (KeyError, HotdataTerminalError):
                return False

    def drop_storage(self) -> None:
        # dlt calls this on dev_mode / refresh to wipe the destination. Dropping the
        # whole instant database is the simplest correct reset; initialize_storage
        # recreates it on the next run.
        try:
            with _hotdata_api(self.config) as api:
                api.drop_managed_database()
        except HotdataTerminalError as exc:
            raise DestinationTerminalException(str(exc)) from exc

    def verify_schema(self, only_tables=None, new_jobs=None):
        """Reject a layout naming a column the table does not have.

        The server rejects it too, but only when the declaration is made — by
        which point a pipeline has extracted, normalised and uploaded. Failing
        here costs nothing and names the column.

        Raised as a terminal exception rather than a warning: unlike a layout on
        an already-existing table (which is merely not applied), this cannot
        succeed on any retry.
        """
        loaded_tables = super().verify_schema(only_tables=only_tables, new_jobs=new_jobs)
        for table in loaded_tables:
            try:
                missing = missing_layout_columns(table)
            except LayoutError as exc:
                # Same reason as _table_layouts in initialize_storage: a rejected
                # hint is a ValueError, which dlt cannot classify as terminal. Both
                # halves of this guard should fail the same way -- a bad transform
                # in a hand-edited schema and a bad column name deserve the same
                # clean terminal error.
                raise DestinationTerminalException(
                    f"table {table.get('name')!r} declares an invalid storage "
                    f"layout: {exc}"
                ) from exc
            if missing:
                raise DestinationTerminalException(
                    f"table {table.get('name')!r} declares a storage layout on "
                    f"column(s) {', '.join(missing)}, which are not in its schema. "
                    f"A partition or sort key must name a column the table has."
                )
        return loaded_tables

    def update_stored_schema(
        self,
        only_tables: Iterable[str] = None,
        expected_update: TSchemaTables = None,
        force: bool = False,
        include_existing_tables: bool = False,
    ) -> TSchemaTables | None:
        # `include_existing_tables` (dlt 1.33) asks for missing columns on tables
        # outside `only_tables` too. Hotdata adds columns as loads arrive, so
        # there is no DDL to run for it here; it is passed through for the base.
        result = super().update_stored_schema(
            only_tables, expected_update, force, include_existing_tables
        )
        try:
            self._write_schema_to_storage()
        except HotdataTerminalError as exc:
            raise DestinationTerminalException(str(exc)) from exc
        return result

    def complete_load(self, load_id: str) -> None:
        now = datetime.now(UTC)
        new_row: dict[str, Any] = {
            "load_id": load_id,
            "schema_name": self.schema.name,
            "status": 0,
            "inserted_at": now,
            "schema_version_hash": self.schema.version_hash,
        }
        try:
            with _hotdata_api(self.config) as api:
                _upload_table(api, self.config, LOADS_TABLE_NAME, [new_row])
        except HotdataTransientError as exc:
            raise DestinationTransientException(str(exc)) from exc
        except HotdataTerminalError as exc:
            raise DestinationTerminalException(str(exc)) from exc
        # After the row that marks this load complete, so a pruned state row is
        # never the one a concurrent reader would have resolved to.
        self._prune_pipeline_state()

    def create_load_job(
        self,
        table: PreparedTableSchema,
        file_path: str,
        load_id: str,
        restore: bool = False,
    ) -> HotdataLoadJob:
        return HotdataLoadJob(file_path, self.config, table)

    def get_stored_schema(self, schema_name: str = None) -> StorageSchemaInfo | None:
        where = f" WHERE schema_name = {self._lit(schema_name)}" if schema_name else ""
        rows = self._query_internal_rows(
            lambda ref: (
                f"SELECT * FROM {ref(VERSION_TABLE_NAME)}{where}"
                f" ORDER BY inserted_at DESC LIMIT 1"
            ),
            tables=(VERSION_TABLE_NAME,),
        )
        if not rows:
            return None
        return StorageSchemaInfo.from_normalized_mapping(rows[0], self.schema.naming)

    def get_stored_schema_by_hash(self, version_hash: str) -> StorageSchemaInfo | None:
        rows = self._query_internal_rows(
            lambda ref: (
                f"SELECT * FROM {ref(VERSION_TABLE_NAME)}"
                f" WHERE version_hash = {self._lit(version_hash)} LIMIT 1"
            ),
            tables=(VERSION_TABLE_NAME,),
        )
        if not rows:
            return None
        return StorageSchemaInfo.from_normalized_mapping(rows[0], self.schema.naming)

    def get_stored_state(self, pipeline_name: str) -> StateInfo | None:
        # Only a state row whose load actually completed counts, so the join to
        # _dlt_loads is what makes the newest row the newest *usable* one.
        # load_id is a monotonically increasing timestamp string, so ordering it
        # descending is ordering by recency.
        rows = self._query_internal_rows(
            lambda ref: (
                f"SELECT s.* FROM {ref(PIPELINE_STATE_TABLE_NAME)} AS s"
                f" JOIN {ref(LOADS_TABLE_NAME)} AS l"
                f" ON l.load_id = s._dlt_load_id"
                f" WHERE s.pipeline_name = {self._lit(pipeline_name)} AND l.status = 0"
                f" ORDER BY s._dlt_load_id DESC LIMIT 1"
            ),
            tables=(PIPELINE_STATE_TABLE_NAME, LOADS_TABLE_NAME),
        )
        if not rows:
            return None
        return StateInfo.from_normalized_mapping(rows[0], self.schema.naming)

    def __enter__(self) -> HotdataJobClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException],
        exc_val: BaseException,
        exc_tb: TracebackType,
    ) -> None:
        pass

    def _internal_ref(self, table_name: str, *, catalog: str) -> str:
        """Fully-qualified reference to an internal table, for pushdown SQL.

        The catalog is the resolved one rather than a literal `default`: a
        database created with a catalog override does not answer to `default`,
        and every reference against it fails to resolve.
        """
        return f'"{catalog}"."{self.config.schema}"."{table_name}"'

    def _lit(self, value: str) -> str:
        return _sql_literal(value)

    def _query_internal_rows(
        self,
        build_sql: Callable[[Callable[[str], str]], str],
        *,
        tables: tuple[str, ...],
    ) -> list[dict[str, Any]]:
        """Run a pushdown query over the internal tables named in `tables`.

        The SQL arrives as a builder rather than a string because every table
        reference has to be qualified with the database's own catalog, and that
        is only known once the database is resolved -- which happens here, not in
        the caller. `build_sql` receives a `ref(table_name)` bound to it.

        These tables are read on every load and grow one row per load, so the
        predicate has to run server-side: fetching them whole and filtering here
        makes the cost of a load scale with the number of loads before it.

        "Nothing stored yet" has to be told apart from a query this code got
        wrong, because reading a real failure as "no rows" is what would let the
        guard in _write_schema_to_storage quietly stop guarding. A table that is
        declared but never loaded is one of those legitimate empties, and the
        server reports it in its own words rather than as a missing relation --
        initialize_storage declares all three internal tables, so the first read
        of a new database lands in exactly that state. Rather than matching more
        phrasing, ask; the probe runs only on the error path, so a query that
        succeeds pays nothing for it.
        """
        with _hotdata_api(self.config) as api:
            try:
                # Inside the try: resolving the catalog reaches the API, and a run
                # with no database resolved yet raises the same KeyError that means
                # "nothing stored".
                sql = build_sql(
                    lambda table_name: self._internal_ref(table_name, catalog=api.catalog)
                )
                table = api.execute_sql(sql)
            except (KeyError, HotdataTerminalError, HotdataTransientError) as exc:
                if _is_missing_storage(exc) or self._awaiting_first_load(api, tables):
                    return []
                # dlt reads retryability off these two exceptions, and a raw
                # framework error reaching it unclassified aborts a run that a
                # retry would have carried.
                if isinstance(exc, HotdataTransientError):
                    raise DestinationTransientException(str(exc)) from exc
                raise DestinationTerminalException(str(exc)) from exc
            return table.to_pylist() if table is not None else []

    def _awaiting_first_load(self, api: HotdataClient, tables: tuple[str, ...]) -> bool:
        """Is any of `tables` declared but not yet holding data?

        Such a table cannot be queried, and for the internal tables that means
        the same thing as an empty result. A table absent from the listing
        counts as well -- there is nothing to read there either.
        """
        try:
            synced = {
                managed.table: managed.synced
                for managed in api.list_managed_tables(schema=self.config.schema)
            }
        except (KeyError, HotdataTerminalError, HotdataTransientError):
            # Cannot tell; leave the original error to be raised.
            return False
        return any(not synced.get(name, False) for name in tables)

    def _write_schema_to_storage(self) -> None:
        """Store the current schema, unless this exact schema is already stored.

        One row per distinct schema, not one per load. The hash is the identity
        of the schema, so a row for it already present means there is nothing new
        to record — writing anyway is what made this table grow without bound,
        and every row carries a full copy of the schema JSON.

        `force` deliberately does not reach here: dlt re-applies DDL under force
        but still declines to write a duplicate version row (see
        SqlJobClientBase.update_stored_schema and the filesystem destination),
        and this destination does no DDL in update_stored_schema at all.
        """
        # The hash to look up has to be the one about to be WRITTEN: to_dict()
        # recomputes the hash for a schema modified since it was loaded, without
        # updating Schema.stored_version_hash, so the two can disagree. Reading
        # one and writing the other would make the guard silently never match.
        schema_dict = self.schema.to_dict()
        if self.get_stored_schema_by_hash(schema_dict["version_hash"]) is not None:
            return

        new_row: dict[str, Any] = {
            "version": schema_dict["version"],
            "engine_version": schema_dict["engine_version"],
            "inserted_at": datetime.now(UTC),
            "schema_name": schema_dict["name"],
            "version_hash": schema_dict["version_hash"],
            "schema": json.dumps(schema_dict),
        }
        try:
            with _hotdata_api(self.config) as api:
                _upload_table(api, self.config, VERSION_TABLE_NAME, [new_row])
        except HotdataTransientError as exc:
            raise DestinationTransientException(str(exc)) from exc
        except HotdataTerminalError as exc:
            raise DestinationTerminalException(str(exc)) from exc

    def _prune_pipeline_state(self) -> None:
        """Trim `_dlt_pipeline_state` to the newest `max_state_files` per pipeline.

        An incremental pipeline writes a state row per run and only the newest
        completed one is ever read, so the rest accumulate forever. Mirrors the
        filesystem destination's max_state_files cleanup.

        Retention keeps the newest rows PER PIPELINE, not for the current one
        only: several pipelines can share a dataset, and `complete_load` does not
        know which pipeline it is running for (only `get_stored_state` is told).
        Grouping is what makes that safe — every pipeline keeps its own newest
        rows no matter which one triggers the trim.

        Rewrites the table with the rows to keep rather than issuing a keyed
        delete. A delete would have to match on `_dlt_id` via the per-load key,
        because internal tables are declared without one (see _table_keys), and
        if a server ignored that key the match would degenerate to "every row" —
        emptying the table, losing every incremental cursor and re-ingesting
        every source from scratch. A rewrite cannot fail that way.

        Two consequences of the rewrite worth knowing. It is amortised: it only
        fires once the slack is a full retention window, so it runs about once
        every `max_state_files` loads rather than on every load. And it is not
        atomic against a concurrent writer — a state row appended by another
        pipeline between the read and the rewrite would be dropped, costing that
        pipeline one run's cursor advance (dlt re-reads state from the newest
        remaining row, so this is a repeated load, not corruption).

        Housekeeping: this runs after the load is already complete, so a failure
        to trim must never fail the load.
        """
        keep = self.config.max_state_files
        if keep < 1:
            return
        state_label = f"{PIPELINE_STATE_TABLE_NAME!r} in the instant database"
        try:
            # Decide on three narrow columns. This runs on every load, and a state
            # row carries the whole compressed state, so reading those is deferred
            # to the loads that actually rewrite.
            index = self._query_internal_rows(
                lambda ref: (
                    "SELECT _dlt_id, _dlt_load_id, pipeline_name FROM "
                    f"{ref(PIPELINE_STATE_TABLE_NAME)}"
                ),
                tables=(PIPELINE_STATE_TABLE_NAME,),
            )
        except (DestinationTerminalException, DestinationTransientException) as exc:
            logger.warning("hotdata: could not read %s to trim it: %s", state_label, exc)
            return
        if len(index) <= keep:
            return

        keep_ids: set[Any] = set()
        by_pipeline: dict[Any, list[dict[str, Any]]] = {}
        for row in index:
            by_pipeline.setdefault(row.get("pipeline_name"), []).append(row)
        for pipeline_rows in by_pipeline.values():
            # load_id is a monotonically increasing timestamp string, so ordering
            # it descending is ordering by recency.
            pipeline_rows.sort(key=lambda r: r["_dlt_load_id"], reverse=True)
            keep_ids.update(r["_dlt_id"] for r in pipeline_rows[:keep])
        dropped = len(index) - len(keep_ids)
        if dropped < keep:
            return

        try:
            rows = self._query_internal_rows(
                lambda ref: f"SELECT * FROM {ref(PIPELINE_STATE_TABLE_NAME)}",
                tables=(PIPELINE_STATE_TABLE_NAME,),
            )
            kept = [r for r in rows if r["_dlt_id"] in keep_ids]
            if not kept or len(kept) == len(rows):
                # The table moved between the two reads (a concurrent load). Doing
                # nothing is always safe here; the next load re-evaluates.
                return
            with _hotdata_api(self.config) as api:
                _upload_table(
                    api,
                    self.config,
                    PIPELINE_STATE_TABLE_NAME,
                    kept,
                    mode="replace",
                )
        except (
            HotdataTerminalError,
            HotdataTransientError,
            DestinationTerminalException,
            DestinationTransientException,
        ) as exc:
            logger.warning(
                "hotdata: could not trim %s (%d stale row(s) left in place): %s",
                PIPELINE_STATE_TABLE_NAME,
                dropped,
                exc,
            )
            return
        logger.info(
            "hotdata: trimmed %s, dropped %d stale row(s), keeping the newest %d per pipeline",
            PIPELINE_STATE_TABLE_NAME,
            dropped,
            keep,
        )
