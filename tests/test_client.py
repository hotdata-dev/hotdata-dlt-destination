from types import SimpleNamespace

import pytest
from hotdata.exceptions import ApiException, ForbiddenException
from hotdata_framework import TablePartitionKey, TableSortKey
from pydantic import ValidationError

from hotdata_dlt_destination.errors import HotdataTerminalError
from hotdata_dlt_destination.hotdata_client import HotdataClient


def _db(db_id: str, name: str = "dlt", conn: str = "conn") -> SimpleNamespace:
    return SimpleNamespace(id=db_id, description=name, default_connection_id=conn)


def _cfg(*, database_id=None, database_name="dlt") -> SimpleNamespace:
    # Stand-in for the shared HotdataClientConfiguration the run binds.
    return SimpleNamespace(database_id=database_id, database_name=database_name)


def _client(runtime, *, config=None) -> HotdataClient:
    client = HotdataClient(
        api_key="k",
        workspace_id="ws",
        api_base_url="https://api.hotdata.dev",
        max_retries=1,
        retry_backoff_seconds=0.0,
    )
    client._runtime = runtime
    if config is not None:
        client.bind_run_cache(config)
    return client


def _install_get_database(monkeypatch, registry: dict) -> None:
    """Patch the id lookup (GET /databases/{id}); unknown ids 404."""

    class FakeDatabasesApi:
        def __init__(self, api):
            pass

        def get_database(self, database_id):
            if database_id not in registry:
                raise ApiException(status=404, reason="not found")
            return registry[database_id]

    monkeypatch.setattr("hotdata_dlt_destination.hotdata_client.DatabasesApi", FakeDatabasesApi)
    monkeypatch.setattr(
        "hotdata_dlt_destination.hotdata_client.managed_database_from_detail", lambda d: d
    )


class _Runtime:
    """Fake runtime tracking instant-database lifecycle calls (no name lookups)."""

    api = None

    def __init__(self, existing_tables=(), layouts=None) -> None:
        self._existing_tables = list(existing_tables)
        self.created: list[tuple] = []
        self.deleted: list[str] = []
        self.added: list[tuple] = []
        # (table, schema) -> (partition_by, sorted_by) as declared. Pre-seed via
        # `layouts=` to stand for a table that already carries a layout.
        self.layouts: dict[tuple, tuple[list, list]] = dict(layouts or {})
        self.uploaded: list[str] = []
        self.loaded: list[tuple] = []
        self.table_lists = 0
        self.layout_reads: list[tuple] = []

    def list_managed_tables(self, database, *, schema):
        self.table_lists += 1
        return [SimpleNamespace(table=t, synced=True) for t in self._existing_tables]

    def managed_table_layout(self, database, table, *, schema):
        """Mirrors the real method: KeyError when the table is not there, so
        "no such table" stays distinguishable from "declared without a layout"."""
        self.layout_reads.append((table, schema))
        if table not in self._existing_tables:
            raise KeyError(table)
        partition_by, sorted_by = self.layouts.get((table, schema), ([], []))
        return SimpleNamespace(
            schema_name=schema,
            table_name=table,
            partition_by=list(partition_by),
            sorted_by=list(sorted_by),
        )

    def add_managed_table(
        self, database, table, *, schema, key=None, partition_by=None, sorted_by=None
    ):
        self.added.append((getattr(database, "id", database), table, schema))
        self.layouts[(table, schema)] = (list(partition_by or []), list(sorted_by or []))
        self._existing_tables.append(table)
        return SimpleNamespace(table=table, schema=schema)

    def create_managed_database(
        self, *, description, schema, tables, keys=None, partition_by=None, sorted_by=None
    ):
        self.created.append((description, schema, list(tables)))
        for tbl in tables:
            self.layouts[(tbl, schema)] = (
                list((partition_by or {}).get(tbl, [])),
                list((sorted_by or {}).get(tbl, [])),
            )
        return _db("new_db", description)

    def delete_managed_database(self, db):
        self.deleted.append(getattr(db, "id", db))

    def upload_parquet(self, path):
        self.uploaded.append(path)
        return "up_1"

    def load_managed_table(self, database, table, *, schema, upload_id, mode="replace", key=None):
        db_id = getattr(database, "id", database)
        self.loaded.append((db_id, table, schema, upload_id))
        return SimpleNamespace(
            connection_id="c",
            schema_name=schema,
            table_name=table,
            row_count=1,
            full_name=f"{db_id}.{schema}.{table}",
        )

    def close(self):
        return None


# --- create on first run (no database_id) ---------------------------------


def test_create_when_no_id_configured() -> None:
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_id=None, database_name="sales"))
    db = client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    # created, labelled by database_name; no read/list happened (nothing to reconcile)
    assert rt.created == [("sales", "public", ["orders"])]
    assert db.id == "new_db"
    assert rt.table_lists == 0
    client.close()


def test_create_logs_new_id(monkeypatch) -> None:
    messages: list[str] = []
    monkeypatch.setattr(
        "hotdata_dlt_destination.hotdata_client.logger.warning",
        lambda msg, *args: messages.append(msg % args if args else msg),
    )
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_name="sales"))
    client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    # the id is surfaced for the user to pin via database_id
    assert any("new_db" in m and "database_id" in m for m in messages)
    client.close()


def test_no_id_and_no_create_raises_keyerror() -> None:
    # is_storage_initialized() path: probe with create disabled and no id -> "not there".
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_id=None))
    with pytest.raises(KeyError):
        client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=False)
    assert rt.created == []
    client.close()


# --- bind an existing database by id --------------------------------------


def test_bind_existing_by_id(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _Runtime(existing_tables=["orders", "customers"])
    client = _client(rt, config=_cfg(database_id="db_1"))
    db = client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    # bound by id; not recreated
    assert db.id == "db_1"
    assert rt.created == []
    client.close()


def test_bind_missing_id_raises_keyerror(monkeypatch) -> None:
    _install_get_database(monkeypatch, {})  # id does not exist -> 404
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_id="db_missing"))
    with pytest.raises(KeyError):
        client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=False)
    assert rt.created == []
    client.close()


def test_is_not_found_walks_cause_chain() -> None:
    # A 404 buried under extra wrapping layers is still recognised, so the clear
    # "database_id was dropped" message survives even if the framework nests errors.
    from hotdata_dlt_destination.hotdata_client import _is_not_found

    inner = ApiException(status=404, reason="not found")
    mid = HotdataTerminalError("wrapped")
    mid.__cause__ = inner
    outer = HotdataTerminalError("outer")
    outer.__cause__ = mid
    assert _is_not_found(outer) is True

    non_404 = HotdataTerminalError("x")
    non_404.__cause__ = ApiException(status=500, reason="boom")
    assert _is_not_found(non_404) is False


def test_bind_missing_id_with_create_raises_clear_error(monkeypatch) -> None:
    # dev_mode/refresh drops the pinned db, then a create-path ensure finds the id
    # gone. It can't be recreated (ids are server-assigned) -> clear terminal error,
    # not a raw KeyError.
    _install_get_database(monkeypatch, {})  # pinned id no longer exists -> 404
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_id="db_dropped"))
    with pytest.raises(HotdataTerminalError, match="db_dropped"):
        client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    assert rt.created == []  # never silently recreated
    client.close()


def test_bind_by_id_evolves_schema_in_place(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_1"))
    client.ensure_managed_database(
        schema="public", tables=["orders", "customers"], create_if_missing=True
    )
    # the missing table is declared in place, addressed by the resolved id
    assert rt.added == [("db_1", "customers", "public")]
    assert rt.created == []
    assert rt.deleted == []
    client.close()


# --- resolve-once / run cache (populated by id or create, never by name) --


def test_resolves_once_and_reuses_run_cache(monkeypatch) -> None:
    reads = {"n": 0}

    class FakeDatabasesApi:
        def __init__(self, api):
            pass

        def get_database(self, database_id):
            reads["n"] += 1
            return _db("db_1", "sales")

    monkeypatch.setattr("hotdata_dlt_destination.hotdata_client.DatabasesApi", FakeDatabasesApi)
    monkeypatch.setattr(
        "hotdata_dlt_destination.hotdata_client.managed_database_from_detail", lambda d: d
    )

    cfg = _cfg(database_id="db_1")
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=cfg)
    client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    # a second client sharing the run config reuses the cached record
    client2 = _client(_Runtime(existing_tables=["orders"]), config=cfg)
    assert client2.resolved_database_id() == "db_1"
    assert reads["n"] == 1  # bound exactly once for the run
    assert cfg._hotdata_db.id == "db_1"
    client.close()
    client2.close()


# --- operations address the resolved record -------------------------------


def test_load_addresses_by_resolved_record(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_dlt": _db("db_dlt", "dlt")})
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_id="db_dlt"))
    upload_id = client.upload_parquet("/tmp/batch.parquet")
    loaded = client.load_managed_table("orders", schema="public", upload_id=upload_id)
    assert upload_id == "up_1"
    assert rt.loaded == [("db_dlt", "orders", "public", "up_1")]
    assert loaded.full_name == "db_dlt.public.orders"
    client.close()


def test_list_managed_tables_by_id(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1")})
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_1"))
    tables = client.list_managed_tables(schema="public")
    assert [t.table for t in tables] == ["orders"]
    client.close()


def _patch_query_apis(monkeypatch, arrow_table, *, arrow_in_hotdata_client: bool) -> dict:
    from hotdata.models.query_response import QueryResponse as _QR

    scopes: dict[str, list] = {"run": [], "result": [], "arrow": []}

    class FakeQueryApi:
        def __init__(self, api):
            pass

        def query(self, request, *, x_database_id):
            return _QR(
                columns=["id"],
                rows=[[1]],
                row_count=1,
                preview_row_count=1,
                truncated=False,
                nullable=[False],
                result_id="r1",
                query_run_id="q1",
                execution_time_ms=1,
            )

    # Which endpoint answers "is it ready?" depends on the installed framework:
    # up to 0.13 it polls `GET /results/{id}`, after that it waits on the query
    # run. Both are faked so this suite does not silently bind to one of them --
    # the assertion below accepts whichever was used.
    class FakeQueryRunsApi:
        def __init__(self, api):
            pass

        def get_query_run(self, query_run_id, *, x_database_id=None):
            scopes["run"].append(x_database_id)
            return SimpleNamespace(
                status="succeeded",
                result_id="r1",
                error_message=None,
                warning_message=None,
            )

    class FakeResultsApi:
        def __init__(self, api):
            pass

        def get_result(self, result_id, *, x_database_id=None, limit=None):
            scopes["result"].append(x_database_id)
            return SimpleNamespace(status="ready", result_id=result_id, error_message=None)

    class FakeArrowResultsApi:
        def __init__(self, api):
            pass

        def get_result_arrow(self, result_id, *, x_database_id):
            scopes["arrow"].append(x_database_id)
            return arrow_table

    monkeypatch.setattr("hotdata_framework.managed_client.QueryApi", FakeQueryApi)
    monkeypatch.setattr("hotdata_framework.managed_client.QueryRunsApi", FakeQueryRunsApi)
    # `raising=False`: the symbol is gone from the module in later framework
    # versions, which stop reading a result body to learn its status.
    monkeypatch.setattr(
        "hotdata_framework.managed_client.ResultsApi", FakeResultsApi, raising=False
    )
    monkeypatch.setattr("hotdata_framework.managed_client.ArrowResultsApi", FakeArrowResultsApi)
    if arrow_in_hotdata_client:
        monkeypatch.setattr(
            "hotdata_dlt_destination.hotdata_client.ArrowResultsApi", FakeArrowResultsApi
        )
    return scopes


def test_execute_sql_carries_database_scope(monkeypatch) -> None:
    import pyarrow as pa

    _install_get_database(monkeypatch, {"db_99": _db("db_99")})
    scopes = _patch_query_apis(monkeypatch, pa.table({"id": [1, 2]}), arrow_in_hotdata_client=True)

    client = _client(_Runtime(), config=_cfg(database_id="db_99"))
    table = client.execute_sql('SELECT * FROM "default"."public"."spans"')
    assert table.num_rows == 2
    assert (scopes["run"] or scopes["result"]) == ["db_99"]
    assert scopes["arrow"] == ["db_99"]
    client.close()


def test_fetch_table_carries_database_scope(monkeypatch) -> None:
    import pyarrow as pa

    _install_get_database(monkeypatch, {"db_42": _db("db_42")})
    scopes = _patch_query_apis(monkeypatch, pa.table({"id": [1]}), arrow_in_hotdata_client=False)
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_42"))
    table = client.fetch_table(schema="public", table="orders")
    assert table is not None and table.num_rows == 1
    assert (scopes["run"] or scopes["result"]) == ["db_42"]
    assert scopes["arrow"] == ["db_42"]
    client.close()


def test_fetch_table_quotes_identifiers(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1")})
    client = _client(_Runtime(existing_tables=['odd"name']), config=_cfg(database_id="db_1"))
    queries: list[str] = []

    def capture(sql: str, *, database_id: str) -> None:
        queries.append(sql)

    monkeypatch.setattr(client, "_query_database_scoped", capture)
    client.fetch_table(schema="public", table='odd"name')
    assert queries == ['SELECT * FROM "default"."public"."odd""name"']
    client.close()


def test_fetch_table_rows_skips_unsynced_tables(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1")})

    class _Unsynced(_Runtime):
        def list_managed_tables(self, database, *, schema):
            return [SimpleNamespace(table="orders", synced=False)]

    client = _client(_Unsynced(), config=_cfg(database_id="db_1"))
    assert client.fetch_table_rows(schema="public", table="orders") == []
    client.close()


# --- drop -----------------------------------------------------------------


def test_drop_deletes_by_id(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1")})
    rt = _Runtime()
    cfg = _cfg(database_id="db_1")
    client = _client(rt, config=cfg)
    client.drop_managed_database()
    assert rt.deleted == ["db_1"]
    assert cfg._hotdata_db is None
    client.close()


def test_drop_noop_without_id() -> None:
    rt = _Runtime()
    client = _client(rt, config=_cfg(database_id=None))
    client.drop_managed_database()
    assert rt.deleted == []
    client.close()


# --- #55: create/upload/query-scoped keys (forbidden reads) bootstrap ------
# Under id-first there is no id to look up on a first run, so the create path
# never issues a read the key isn't allowed to make -- create just succeeds.


class _CreateScopedRuntime(_Runtime):
    """A create-scoped key: any read (get_database / list) is forbidden."""

    def list_managed_tables(self, database, *, schema):
        raise ForbiddenException(status=403, reason="ACCESS_DENIED")


def test_create_scoped_key_bootstraps_without_read(monkeypatch) -> None:
    # get_database must never be called on the create path.
    called = {"get": 0}

    class FakeDatabasesApi:
        def __init__(self, api):
            pass

        def get_database(self, database_id):
            called["get"] += 1
            raise ForbiddenException(status=403, reason="ACCESS_DENIED")

    monkeypatch.setattr("hotdata_dlt_destination.hotdata_client.DatabasesApi", FakeDatabasesApi)

    rt = _CreateScopedRuntime()
    cfg = _cfg(database_id=None, database_name="dlt")
    client = _client(rt, config=cfg)
    db = client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    assert rt.created == [("dlt", "public", ["orders"])]
    assert db.id == "new_db"
    assert called["get"] == 0  # never attempted a forbidden read
    assert cfg._hotdata_db.id == "new_db"
    client.close()


def test_create_scoped_load_reuses_cache_without_read(monkeypatch) -> None:
    class FakeDatabasesApi:
        def __init__(self, api):
            pass

        def get_database(self, database_id):
            raise ForbiddenException(status=403, reason="ACCESS_DENIED")

    monkeypatch.setattr("hotdata_dlt_destination.hotdata_client.DatabasesApi", FakeDatabasesApi)

    rt = _CreateScopedRuntime()
    cfg = _cfg(database_id=None, database_name="dlt")
    client = _client(rt, config=cfg)
    client.ensure_managed_database(schema="public", tables=["orders"], create_if_missing=True)
    # a load in the same run resolves from cache and hands the record straight through
    client.load_managed_table("orders", schema="public", upload_id="u1")
    assert rt.loaded == [("new_db", "orders", "public", "u1")]
    client.close()


# --- newly_declared, which decides whether a table gets seeded ----------------
#
# The consumer of this is initialize_storage's replace seed. The seed is a
# zero-row REPLACE load, so a table wrongly reported as new is EMPTIED. That
# makes this the one attribute here whose failure destroys data rather than
# merely misconfiguring something.


def test_newly_declared_excludes_tables_that_already_exist(monkeypatch) -> None:
    """`orders` exists, `customers` does not. Only `customers` may be seeded —
    reporting `orders` would empty it."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public", tables=["orders", "customers"], create_if_missing=True
    )

    assert client.newly_declared == {"customers"}
    client.close()


def test_newly_declared_is_every_table_on_a_fresh_database(monkeypatch) -> None:
    """A database created in this run declared all its tables, so all of them are
    new and none can be holding data."""
    _install_get_database(monkeypatch, {})
    rt = _Runtime()
    client = _client(rt, config=_cfg())

    client.ensure_managed_database(
        schema="public", tables=["orders", "customers"], create_if_missing=True
    )

    assert client.newly_declared == {"orders", "customers"}
    client.close()


def test_newly_declared_is_empty_when_nothing_is_declared(monkeypatch) -> None:
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public", tables=["orders"], create_if_missing=True
    )

    assert client.newly_declared == set()
    client.close()


def test_layout_is_passed_only_for_tables_being_declared(monkeypatch) -> None:
    """A layout cannot be applied to an existing table, so it must not be sent for
    one — and the caller gets a warning instead."""
    from hotdata_framework import TablePartitionKey

    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_1"))
    parts = [TablePartitionKey(column="event_date", transform="identity")]

    client.ensure_managed_database(
        schema="public",
        tables=["orders", "customers"],
        partition_by={"orders": parts, "customers": parts},
        create_if_missing=True,
    )

    # customers was declared, so its layout went to the API...
    assert [k.column for k in rt.layouts[("customers", "public")][0]] == ["event_date"]
    # ...and orders was never re-declared at all.
    assert [t for _db_id, t, _s in rt.added] == ["customers"]
    client.close()


# --- the layout warning on an already-existing table --------------------------
#
# _reconcile_tables runs on every load, and dlt calls initialize_storage twice per
# load package, so anything unconditional here is emitted twice per table per load
# forever. The declared layout is compared against the stored one first, because a
# warning a correctly-configured pipeline can never silence is noise that trains
# people to ignore the case that matters.
#
# These capture via logger.warning rather than caplog: this module logs through
# dlt's logger, which does not propagate to caplog — so a caplog assertion for an
# ABSENT warning passes no matter what the code does.


def _warnings(monkeypatch) -> list[str]:
    messages: list[str] = []
    monkeypatch.setattr(
        "hotdata_dlt_destination.hotdata_client.logger.warning",
        lambda msg, *args: messages.append(msg % args if args else msg),
    )
    return messages


def _p(column: str, transform: str = "identity"):
    return TablePartitionKey(column=column, transform=transform)


def _s(column: str, direction=None, nulls=None):
    return TableSortKey(column=column, direction=direction, nulls=nulls)


def _existing(*, partition_by=(), sorted_by=()):
    """A bound database whose `orders` table already carries this layout."""
    return _Runtime(
        existing_tables=["orders"],
        layouts={("orders", "public"): (list(partition_by), list(sorted_by))},
    )


def test_no_warning_when_the_existing_layout_already_matches(monkeypatch) -> None:
    """The table has exactly what is being declared, so there is nothing to say."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    messages = _warnings(monkeypatch)
    rt = _existing(partition_by=[_p("event_date")], sorted_by=[_s("event_time", "asc", "last")])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public",
        tables=["orders"],
        partition_by={"orders": [_p("event_date")]},
        sorted_by={"orders": [_s("event_time", "asc", "last")]},
        create_if_missing=True,
    )

    assert not [m for m in messages if "NOT applied" in m], messages
    client.close()


def test_unset_sort_direction_matches_whatever_the_server_resolved(monkeypatch) -> None:
    """Declaring a sort column without a direction means "use the server default",
    so the resolved value reported back is not a difference. Comparing them naively
    is what made this warn on every load of a correct pipeline."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    messages = _warnings(monkeypatch)
    rt = _existing(sorted_by=[_s("event_time", "asc", "last")])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public",
        tables=["orders"],
        sorted_by={"orders": [_s("event_time")]},
        create_if_missing=True,
    )

    assert not [m for m in messages if "NOT applied" in m], messages
    client.close()


def test_warns_when_the_existing_layout_actually_differs(monkeypatch) -> None:
    """The case the warning exists for: partitioned on a different column, and no
    call can change that."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    messages = _warnings(monkeypatch)
    rt = _existing(partition_by=[_p("region")])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public",
        tables=["orders"],
        partition_by={"orders": [_p("event_date")]},
        create_if_missing=True,
    )

    assert [m for m in messages if "NOT applied" in m], messages
    client.close()


def test_sort_key_order_is_a_difference(monkeypatch) -> None:
    """Same columns, opposite order. Order is the whole reason the explicit hints
    exist, so it has to count as a mismatch."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    messages = _warnings(monkeypatch)
    rt = _existing(sorted_by=[_s("tag_mac"), _s("event_time")])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public",
        tables=["orders"],
        sorted_by={"orders": [_s("event_time"), _s("tag_mac")]},
        create_if_missing=True,
    )

    assert [m for m in messages if "NOT applied" in m], messages
    client.close()


def test_an_unreadable_layout_warns_rather_than_going_quiet(monkeypatch) -> None:
    """If the layout cannot be read, a real mismatch may be there. Silence would be
    the wrong default for something with no repair path."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    messages = _warnings(monkeypatch)
    rt = _existing(partition_by=[_p("event_date")])

    def boom(*_a, **_k):
        raise ApiException(status=503, reason="unavailable")

    rt.managed_table_layout = boom
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public",
        tables=["orders"],
        partition_by={"orders": [_p("event_date")]},
        create_if_missing=True,
    )

    assert [m for m in messages if "NOT applied" in m], messages
    client.close()


def test_a_table_declaring_no_layout_is_never_read_back(monkeypatch) -> None:
    """The layout read is an extra request per table, so it must only happen when a
    layout was actually declared on an existing table."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _Runtime(existing_tables=["orders"])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public", tables=["orders"], create_if_missing=True
    )

    assert rt.layout_reads == []
    client.close()


def test_a_missing_layout_method_is_loud_not_swallowed(monkeypatch) -> None:
    """The broad `except` around the layout read must not hide a shape mismatch.

    If the framework moves or renames `managed_table_layout`, the AttributeError
    would otherwise be folded into "could not read" — silently restoring the
    permanent "NOT applied" warning, and paying an extra request per table for it.
    """
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _existing(partition_by=[_p("event_date")])
    monkeypatch.delattr(type(rt), "managed_table_layout")
    client = _client(rt, config=_cfg(database_id="db_1"))

    with pytest.raises(Exception) as caught:
        client.ensure_managed_database(
            schema="public",
            tables=["orders"],
            partition_by={"orders": [_p("event_date")]},
            create_if_missing=True,
        )
    chain, exc = [], caught.value
    while exc is not None:
        chain.append(type(exc))
        exc = exc.__cause__
    assert AttributeError in chain, chain
    client.close()


def test_a_changed_layout_signature_is_loud_not_swallowed(monkeypatch) -> None:
    """Same reasoning for the keyword names: a TypeError from calling it wrongly is
    our bug, not an API failure, so it must not degrade into a warning."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    rt = _existing(partition_by=[_p("event_date")])
    rt.managed_table_layout = lambda database, table, *, namespace: None
    client = _client(rt, config=_cfg(database_id="db_1"))

    with pytest.raises(Exception) as caught:
        client.ensure_managed_database(
            schema="public",
            tables=["orders"],
            partition_by={"orders": [_p("event_date")]},
            create_if_missing=True,
        )
    chain, exc = [], caught.value
    while exc is not None:
        chain.append(type(exc))
        exc = exc.__cause__
    assert TypeError in chain, chain
    client.close()


def test_a_partition_transform_can_never_be_unset() -> None:
    """Pins why the transform comparison needs no identity/unset tolerance, unlike
    the sort direction: the model rejects an unset transform outright, so the server
    cannot report one back. If this ever starts constructing, the comparison in
    _layout_already_matches needs the same tolerance the sort keys get."""
    with pytest.raises(ValidationError):
        TablePartitionKey(column="event_date", transform=None)


def test_partition_transform_comparison_folds_case(monkeypatch) -> None:
    """Declared transforms are lowercased on the way in, so a differently-cased
    value reported back is not a real difference."""
    _install_get_database(monkeypatch, {"db_1": _db("db_1", "sales")})
    messages = _warnings(monkeypatch)
    rt = _existing(partition_by=[TablePartitionKey(column="event_date", transform="DAY")])
    client = _client(rt, config=_cfg(database_id="db_1"))

    client.ensure_managed_database(
        schema="public",
        tables=["orders"],
        partition_by={"orders": [_p("event_date", "day")]},
        create_if_missing=True,
    )

    assert not [m for m in messages if "NOT applied" in m], messages
    client.close()
