from __future__ import annotations

import re
from datetime import UTC, datetime
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dlt.common.destination.exceptions import DestinationTerminalException
from dlt.common.schema import Schema
from dlt.common.schema.typing import (
    LOADS_TABLE_NAME,
    PIPELINE_STATE_TABLE_NAME,
    VERSION_TABLE_NAME,
)

from hotdata_dlt_destination import hotdata
from hotdata_dlt_destination import job_client as jc
from hotdata_dlt_destination.configuration import HotdataClientConfiguration, HotdataCredentials
from hotdata_dlt_destination.errors import UNDEFINED_RELATION_MARKERS, HotdataTerminalError
from hotdata_dlt_destination.job_client import HotdataJobClient, HotdataLoadJob, _declared_tables
from hotdata_dlt_destination.merge import split_hard_delete_file
from hotdata_dlt_destination.parquet import (
    MAX_BATCH_ROWS,
    iter_bounded_batches,
    open_parquet,
)


def _make_fake_api_cls(store: dict[str, pa.Table]):
    """A fake instant-database client backed by an in-memory ``store`` dict.

    Each ``_hotdata_api`` context constructs a fresh instance, so state must
    live in the shared ``store`` rather than on the instance.
    """

    class FakeApi:
        # A database created without a catalog override answers to "default".
        # test_internal_ref_uses_the_databases_own_catalog covers the override.
        catalog = "default"

        def __init__(self, **_kwargs: object) -> None:
            self._pending: pa.Table | None = None

        def bind_run_cache(self, cache: object) -> None:
            return None

        def ensure_managed_database(
            self, *, schema, tables, keys=None, partition_by=None, sorted_by=None,
            create_if_missing,
        ):
            # Nothing declared here, so nothing is newly created — which is what
            # stops initialize_storage seeding tables that may already hold data.
            self.newly_declared = set()
            return SimpleNamespace(id="db_1")

        def fetch_table(self, *, schema, table):
            return store.get(table)

        def list_managed_tables(self, *, schema):
            # Every table in the store is declared AND loaded; a table that is
            # declared but awaiting its first load is modelled per-test.
            return [SimpleNamespace(table=name, synced=True) for name in store]

        def execute_sql(self, sql: str) -> pa.Table:
            """Run the pushdown reads on a real engine, so dialect behaviour matches.

            The internal-table reads carry their predicate in SQL (WHERE / ORDER
            BY / LIMIT / a join), so a store lookup cannot stand in for them.
            """
            from datafusion import SessionContext

            ctx = SessionContext()
            for name, tbl in store.items():
                # An empty pyarrow table yields NO batches, and DataFusion panics
                # registering a zero-batch partition.
                batches = tbl.to_batches() or [
                    pa.RecordBatch.from_pylist([], schema=tbl.schema)
                ]
                ctx.register_record_batches(name, [batches])
            # Strip the "<catalog>"."<schema>". qualifier so bare names resolve.
            # Any catalog, not just "default": a database created with an override
            # answers to that name instead.
            rewritten = re.sub(r'"[^"]+"\."[^"]+"\.(?=")', "", sql)
            try:
                return ctx.sql(rewritten).to_arrow_table()
            except Exception as exc:
                # The real client surfaces query failures as HotdataTerminalError;
                # an unknown table has to look the same here so the production
                # "nothing stored yet" path is what the tests exercise.
                raise HotdataTerminalError(str(exc)) from exc

        def table_is_loaded(self, *, schema, table):
            return table in store

        def upload_parquet(self, path: str) -> str:
            self._pending = pq.read_table(path)
            return "upload_1"

        def load_managed_table(self, table, *, schema, upload_id, mode="replace", key=None):
            assert self._pending is not None
            # Mode-faithful, like the server: append accumulates, replace
            # overwrites, delete removes the incoming keys.
            existing = store.get(table)
            if mode == "append" and existing is not None:
                store[table] = pa.concat_tables(
                    [existing, self._pending], promote_options="permissive"
                )
            elif mode == "delete":
                if existing is not None:
                    assert key, "delete needs a key"
                    doomed = {
                        tuple(r[k] for k in key) for r in self._pending.to_pylist()
                    }
                    kept = [
                        r for r in existing.to_pylist()
                        if tuple(r[k] for k in key) not in doomed
                    ]
                    store[table] = pa.Table.from_pylist(kept, schema=existing.schema)
            else:
                store[table] = self._pending
            return SimpleNamespace(full_name=f"db_1.{schema}.{table}")

        def close(self) -> None:
            return None

    return FakeApi


def _config(**overrides) -> HotdataClientConfiguration:
    base = {
        "credentials": HotdataCredentials(api_key="k"),
        "workspace_id": "ws",
        "database_name": "dlt",
        "schema": "public",
        "write_disposition": "append",
        "create_database_if_missing": True,
        "max_retries": 1,
        "retry_backoff_seconds": 0.0,
    }
    base.update(overrides)
    return HotdataClientConfiguration(**base)


# --- declared tables ---


def test_declared_tables_includes_internal_and_target() -> None:
    from hotdata_dlt_destination.contracts import TableContract

    contract = TableContract.from_table_schema(
        {"name": "orders"}, database_name="dlt", schema="public"
    )
    tables = _declared_tables(contract=contract, declared_tables=["customers"])
    assert "orders" in tables
    assert "customers" in tables
    assert VERSION_TABLE_NAME in tables
    assert LOADS_TABLE_NAME in tables
    assert PIPELINE_STATE_TABLE_NAME in tables


# --- load job ---


def _write_parquet(
    tmp_path, rows: list[dict], table: str = "orders", file_id: str = "abc123"
) -> str:
    # RunnableLoadJob parses the file name as table_name.file_id.retry_count.file_format
    path = str(tmp_path / f"{table}.{file_id}.0.parquet")
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def test_load_job_replace_uploads_incoming(tmp_path, monkeypatch) -> None:
    store: dict[str, pa.Table] = {}
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))

    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}, {"id": 2, "_dlt_id": "b"}])
    job = HotdataLoadJob(path, _config(), {"name": "orders", "write_disposition": "replace"})
    job.run()

    assert store["orders"].to_pylist() == [
        {"id": 1, "_dlt_id": "a"},
        {"id": 2, "_dlt_id": "b"},
    ]


def test_replace_multi_file_keeps_all_files(tmp_path, monkeypatch) -> None:
    # A table split across multiple parquet files (DATA_WRITER__FILE_MAX_BYTES)
    # runs one load job per file. Replace semantics come from the package-init
    # truncate; each file job must APPEND, or every file wipes the previous one
    # and only the last file's rows survive.
    store: dict[str, pa.Table] = {}
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))

    for file_id, rows in (
        ("aaa", [{"id": 1, "_dlt_id": "a"}]),
        ("bbb", [{"id": 2, "_dlt_id": "b"}]),
        ("ccc", [{"id": 3, "_dlt_id": "c"}]),
    ):
        path = _write_parquet(tmp_path, rows, file_id=file_id)
        HotdataLoadJob(path, _config(), {"name": "orders", "write_disposition": "replace"}).run()

    assert sorted(r["id"] for r in store["orders"].to_pylist()) == [1, 2, 3]


def test_replace_file_jobs_load_with_append_mode(tmp_path, monkeypatch) -> None:
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    job = HotdataLoadJob(path, _config(), {"name": "orders", "write_disposition": "replace"})
    job.run()
    assert calls["mode"] == "append"
    assert calls.get("fetches", 0) == 0


def test_initialize_storage_truncates_replace_tables(monkeypatch) -> None:
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    schema = Schema("events")
    schema.update_table(
        {
            "name": "orders",
            "write_disposition": "replace",
            "columns": {"id": {"name": "id", "data_type": "bigint"}},
        }
    )
    client = HotdataJobClient(schema, _config(), hotdata().capabilities())

    client.initialize_storage(truncate_tables=["orders", "_dlt_loads"])

    # orders emptied via a zero-row replace load (the API's only truncate — the
    # delete-table endpoint tombstones); internal dlt tables never truncated.
    assert calls.get("loads") == [("orders", "replace", 0)]


def test_load_job_merge_combines_with_existing(tmp_path, monkeypatch) -> None:
    store: dict[str, pa.Table] = {
        "orders": pa.Table.from_pylist([{"id": 1, "_dlt_id": "a", "v": "old"}])
    }
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))

    path = _write_parquet(
        tmp_path,
        [{"id": 1, "_dlt_id": "a", "v": "new"}, {"id": 2, "_dlt_id": "b", "v": "added"}],
    )
    job = HotdataLoadJob(
        path,
        _config(),
        {"name": "orders", "write_disposition": "merge", "primary_key": ["id"]},
    )
    job.run()

    assert store["orders"].to_pylist() == [
        {"id": 1, "_dlt_id": "a", "v": "new"},
        {"id": 2, "_dlt_id": "b", "v": "added"},
    ]


def _recording_api_cls(calls: dict, reject_mode: str | None = None):
    from hotdata_dlt_destination.errors import HotdataTerminalError

    class RecordingApi:
        def __init__(self, **_kwargs: object) -> None:
            self._pending = None

        def bind_run_cache(self, cache: object) -> None:
            return None

        def ensure_managed_database(
            self, *, schema, tables, keys=None, partition_by=None, sorted_by=None,
            create_if_missing,
        ):
            calls["keys"] = keys
            calls["partition_by"] = partition_by
            calls["sorted_by"] = sorted_by
            self.newly_declared = set()
            return SimpleNamespace(id="db_1")

        def fetch_table(self, *, schema, table):
            calls["fetches"] = calls.get("fetches", 0) + 1

        def table_is_loaded(self, *, schema, table):
            # A table is never-loaded unless the test says otherwise.
            return calls.get("loaded", False)

        def stored_column_types(self, *, schema):
            return {}

        def upload_parquet(self, path: str) -> str:
            calls.setdefault("upload_paths", []).append(path)
            self._pending = pq.read_table(path)
            return "upload_1"

        def load_managed_table(self, table, *, schema, upload_id, mode="replace", key=None):
            calls.setdefault("modes", []).append(mode)
            calls["mode"] = mode
            calls["load_key"] = key
            calls.setdefault("load_keys", []).append(key)
            pending = self._pending.to_pylist() if self._pending is not None else None
            calls.setdefault("uploads", []).append((mode, pending))
            calls.setdefault("loads", []).append(
                (table, mode, self._pending.num_rows if self._pending is not None else None)
            )
            if reject_mode is not None and mode == reject_mode:
                raise HotdataTerminalError(f"{table}: no declared key; required for mode={mode}")
            return SimpleNamespace(full_name=f"db_1.{schema}.{table}")

        def close(self) -> None:
            return None

    return RecordingApi


def test_merge_with_key_uses_native_upsert_no_rmw(tmp_path, monkeypatch) -> None:
    # merge + a declared primary key -> native mode=upsert, key declared on
    # ensure, and NO full-table read-modify-write.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    job = HotdataLoadJob(
        path, _config(), {"name": "orders", "write_disposition": "merge", "primary_key": ["id"]}
    )
    job.run()
    assert calls["mode"] == "upsert"
    assert calls.get("fetches", 0) == 0
    assert calls["keys"] == {"orders": ["id"]}
    # The per-load key is sent on the upsert (matches even without a declared key).
    assert calls["load_key"] == ["id"]


def test_append_uses_native_append_no_rmw(tmp_path, monkeypatch) -> None:
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    job = HotdataLoadJob(path, _config(), {"name": "orders", "write_disposition": "append"})
    job.run()
    assert calls["mode"] == "append"
    assert calls.get("fetches", 0) == 0


def test_keyless_merge_falls_back_to_rmw_replace(tmp_path, monkeypatch) -> None:
    # merge with no resolvable key -> client-side combine, then replace.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    job = HotdataLoadJob(path, _config(), {"name": "orders", "write_disposition": "merge"})
    job.run()
    assert calls["mode"] == "replace"
    assert calls.get("fetches", 0) == 1


def test_insert_only_merge_does_not_native_upsert(tmp_path, monkeypatch) -> None:
    # insert-only is a merge *strategy* (write_disposition is still "merge"); it
    # must NOT take the native upsert path, which would update existing rows.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    job = HotdataLoadJob(
        path,
        _config(),
        {
            "name": "orders",
            "write_disposition": "merge",
            "primary_key": ["id"],
            "x-merge-strategy": "insert-only",
        },
    )
    job.run()
    assert calls["mode"] == "replace"  # client-side combine, not native upsert
    assert calls.get("fetches", 0) == 1


def test_upsert_falls_back_to_rmw_on_missing_server_key(tmp_path, monkeypatch) -> None:
    # A table created before server-side key support has no declared key and
    # rejects upsert; the connector must fall back to combine + replace, not fail.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls, reject_mode="upsert"))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    job = HotdataLoadJob(
        path, _config(), {"name": "orders", "write_disposition": "merge", "primary_key": ["id"]}
    )
    job.run()  # must not raise
    assert calls["modes"] == ["upsert", "replace"]  # tried native, then fell back
    assert calls.get("fetches", 0) == 1


def test_merge_hard_delete_splits_upsert_and_delete(tmp_path, monkeypatch) -> None:
    # A merge batch carrying a hard_delete column -> upsert the live rows, delete
    # the flagged rows by key. The delete upload carries key columns only.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(
        tmp_path,
        [
            {"id": 1, "v": "a", "_dlt_id": "x", "deleted": False},
            {"id": 2, "v": "b", "_dlt_id": "y", "deleted": True},
        ],
    )
    table = {
        "name": "orders",
        "write_disposition": "merge",
        "columns": {
            "id": {"name": "id", "data_type": "bigint", "primary_key": True},
            "deleted": {"name": "deleted", "data_type": "bool", "hard_delete": True},
        },
    }
    HotdataLoadJob(path, _config(), table).run()

    assert calls["modes"] == ["upsert", "delete"]
    uploads = dict(calls["uploads"])
    assert [r["id"] for r in uploads["upsert"]] == [1]
    assert uploads["delete"] == [{"id": 2}]  # only the flagged key, key columns only
    assert calls.get("fetches", 0) == 0  # native path, no read-modify-write


def _hd_table(*, strategy: str | None = None, keyed: bool = True, flag: str = "deleted") -> dict:
    cols: dict = {flag: {"name": flag, "data_type": "bool", "hard_delete": True}}
    if keyed:
        cols["id"] = {"name": "id", "data_type": "bigint", "primary_key": True}
    table: dict = {"name": "orders", "write_disposition": "merge", "columns": cols}
    if strategy:
        table["x-merge-strategy"] = strategy
    return table


def test_insert_only_hard_delete_excludes_flagged_rows(tmp_path, monkeypatch) -> None:
    # insert-only + hard_delete: a flagged row must NOT be inserted as live data.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(
        tmp_path,
        [{"id": 1, "_dlt_id": "x", "deleted": False}, {"id": 2, "_dlt_id": "y", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table(strategy="insert-only")).run()
    assert calls["modes"] == ["replace"]  # insert-only -> client combine + replace
    assert [r["id"] for r in dict(calls["uploads"])["replace"]] == [1]  # id=2 not written


def test_keyless_merge_hard_delete_excludes_flagged_rows(tmp_path, monkeypatch) -> None:
    # merge with no primary_key + hard_delete: a flagged row must not land as live data.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(
        tmp_path,
        [{"id": 1, "_dlt_id": "x", "deleted": False}, {"id": 2, "_dlt_id": "y", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table(keyed=False)).run()
    assert calls["modes"] == ["replace"]
    assert [r["id"] for r in dict(calls["uploads"])["replace"]] == [1]  # id=2 not written


def test_merge_hard_delete_all_flagged_into_never_loaded_is_an_empty_replace(
    tmp_path, monkeypatch
) -> None:
    # Every row flagged and the table never loaded: nothing to delete, and a
    # native delete fails on a never-loaded table. A zero-row replace gives it
    # its first load, without reading the table.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(
        tmp_path,
        [{"id": 1, "_dlt_id": "x", "deleted": True}, {"id": 2, "_dlt_id": "y", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table()).run()
    assert calls["modes"] == ["replace"]
    assert dict(calls["uploads"])["replace"] == []
    assert calls.get("fetches", 0) == 0


def test_merge_hard_delete_all_flagged_into_loaded_is_a_native_delete(
    tmp_path, monkeypatch
) -> None:
    # Every row flagged and the table loaded: delete the keys natively rather
    # than download the table and replace it.
    calls: dict = {"loaded": True}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(
        tmp_path,
        [{"id": 1, "_dlt_id": "x", "deleted": True}, {"id": 2, "_dlt_id": "y", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table()).run()
    assert calls["modes"] == ["delete"]
    assert dict(calls["uploads"])["delete"] == [{"id": 1}, {"id": 2}]
    assert calls.get("fetches", 0) == 0


def test_merge_hard_delete_all_flagged_removes_keys_from_populated(tmp_path, monkeypatch) -> None:
    store = {
        "orders": pa.Table.from_pylist(
            [
                {"id": 1, "_dlt_id": "a", "deleted": False},
                {"id": 2, "_dlt_id": "b", "deleted": False},
            ]
        )
    }
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "x", "deleted": True}])
    HotdataLoadJob(path, _config(), _hd_table()).run()
    assert [r["id"] for r in store["orders"].to_pylist()] == [2]


def test_insert_only_hard_delete_into_populated_excludes_flagged(tmp_path, monkeypatch) -> None:
    # insert-only into a NON-empty table exercises combine_tables' insert-only
    # branch: a flagged row must not be inserted; existing rows survive.
    store = {"orders": pa.Table.from_pylist([{"id": 100, "_dlt_id": "seed", "deleted": False}])}
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))
    path = _write_parquet(
        tmp_path,
        [{"id": 3, "_dlt_id": "n", "deleted": False}, {"id": 4, "_dlt_id": "m", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table(strategy="insert-only")).run()
    assert sorted(r["id"] for r in store["orders"].to_pylist()) == [3, 100]  # 4 flagged, dropped


def test_keyless_merge_hard_delete_into_populated_drops_flagged(tmp_path, monkeypatch) -> None:
    # keyless merge into a NON-empty table exercises combine_tables' merge branch
    # hard-delete handling: flagged incoming dropped; existing rows survive.
    store = {"orders": pa.Table.from_pylist([{"id": 100, "_dlt_id": "seed", "deleted": False}])}
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))
    path = _write_parquet(
        tmp_path,
        [{"id": 3, "_dlt_id": "n", "deleted": False}, {"id": 4, "_dlt_id": "m", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table(keyed=False)).run()
    assert sorted(r["id"] for r in store["orders"].to_pylist()) == [3, 100]  # 4 flagged, dropped


def test_hard_delete_column_in_primary_key_is_terminal(tmp_path, monkeypatch) -> None:
    # A key column doubling as the delete flag would corrupt the delete -> fail fast.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "a"}])
    table = {
        "name": "orders",
        "write_disposition": "merge",
        "columns": {
            "id": {"name": "id", "data_type": "bigint", "primary_key": True, "hard_delete": True}
        },
    }
    with pytest.raises(DestinationTerminalException):
        HotdataLoadJob(path, _config(), table).run()


def test_merge_hard_delete_non_bool_deletes_on_not_null(tmp_path, monkeypatch) -> None:
    # A non-bool hard_delete column (e.g. deleted_at) deletes on NOT NULL.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write_parquet(
        tmp_path,
        [
            {"id": 1, "_dlt_id": "x", "deleted_at": None},
            {"id": 2, "_dlt_id": "y", "deleted_at": "2026-01-01"},
        ],
    )
    table = {
        "name": "orders",
        "write_disposition": "merge",
        "columns": {
            "id": {"name": "id", "data_type": "bigint", "primary_key": True},
            "deleted_at": {"name": "deleted_at", "data_type": "text", "hard_delete": True},
        },
    }
    HotdataLoadJob(path, _config(), table).run()
    assert calls["modes"] == ["upsert", "delete"]
    uploads = dict(calls["uploads"])
    assert [r["id"] for r in uploads["upsert"]] == [1]  # null deleted_at -> live
    assert [r["id"] for r in uploads["delete"]] == [2]  # non-null deleted_at -> delete


def test_hard_delete_fallback_on_missing_server_key_excludes_flagged(tmp_path, monkeypatch) -> None:
    # Server rejects upsert (no declared key) -> combine + replace fallback that
    # still drops the hard-delete-flagged rows.
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls, reject_mode="upsert"))
    path = _write_parquet(
        tmp_path,
        [{"id": 1, "_dlt_id": "x", "deleted": False}, {"id": 2, "_dlt_id": "y", "deleted": True}],
    )
    HotdataLoadJob(path, _config(), _hd_table()).run()  # must not raise
    assert calls["modes"] == ["upsert", "replace"]  # native upsert rejected -> fallback
    assert [r["id"] for r in dict(calls["uploads"])["replace"]] == [1]  # id=2 not written


# --- state sync ---


def _client(store: dict[str, pa.Table], monkeypatch, **config_overrides) -> HotdataJobClient:
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))
    schema = Schema("events")
    return HotdataJobClient(schema, _config(**config_overrides), hotdata().capabilities())


def test_complete_load_appends_loads_row(monkeypatch) -> None:
    store: dict[str, pa.Table] = {}
    client = _client(store, monkeypatch)
    client.complete_load("load_1")

    rows = store[LOADS_TABLE_NAME].to_pylist()
    assert len(rows) == 1
    assert rows[0]["load_id"] == "load_1"
    assert rows[0]["status"] == 0


def test_is_storage_initialized_false_when_missing(monkeypatch) -> None:
    class MissingApi:
        def __init__(self, **_kwargs: object) -> None:
            pass

        def bind_run_cache(self, cache: object) -> None:
            return None

        def ensure_managed_database(self, *, schema, tables, keys=None, create_if_missing):
            raise KeyError("db_1")

        def close(self) -> None:
            return None

    monkeypatch.setattr(jc, "HotdataClient", MissingApi)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())
    assert client.is_storage_initialized() is False


def test_get_stored_state_filters_by_completed_loads(monkeypatch) -> None:
    now = datetime.now(UTC)
    store: dict[str, pa.Table] = {
        LOADS_TABLE_NAME: pa.Table.from_pylist(
            [{"load_id": "load_1", "status": 0}, {"load_id": "load_2", "status": 0}]
        ),
        PIPELINE_STATE_TABLE_NAME: pa.Table.from_pylist(
            [
                {
                    "version": 1,
                    "engine_version": 1,
                    "pipeline_name": "events",
                    "state": "s1",
                    "created_at": now,
                    "version_hash": "h1",
                    "_dlt_load_id": "load_1",
                },
                {
                    "version": 2,
                    "engine_version": 1,
                    "pipeline_name": "events",
                    "state": "s2",
                    "created_at": now,
                    "version_hash": "h2",
                    "_dlt_load_id": "load_2",
                },
            ]
        ),
    }
    client = _client(store, monkeypatch)
    info = client.get_stored_state("events")
    assert info is not None
    # load_2 is the most recent completed load
    assert info.state == "s2"
    assert info._dlt_load_id == "load_2"


def test_get_stored_state_none_when_no_completed_loads(monkeypatch) -> None:
    store: dict[str, pa.Table] = {}
    client = _client(store, monkeypatch)
    assert client.get_stored_state("events") is None


def test_get_stored_schema_returns_latest(monkeypatch) -> None:
    older = datetime(2024, 1, 1, tzinfo=UTC)
    newer = datetime(2024, 6, 1, tzinfo=UTC)
    store: dict[str, pa.Table] = {
        VERSION_TABLE_NAME: pa.Table.from_pylist(
            [
                {
                    "version": 1,
                    "engine_version": 1,
                    "inserted_at": older,
                    "schema_name": "events",
                    "version_hash": "old",
                    "schema": "{}",
                },
                {
                    "version": 2,
                    "engine_version": 1,
                    "inserted_at": newer,
                    "schema_name": "events",
                    "version_hash": "new",
                    "schema": "{}",
                },
            ]
        )
    }
    client = _client(store, monkeypatch)
    info = client.get_stored_schema()
    assert info is not None
    assert info.version_hash == "new"


# --- storage layout -----------------------------------------------------------
#
# Two things can go wrong here and only one is loud. A hint that never reaches
# the API leaves a permanently unpartitioned table; a seed that fires on the
# wrong table EMPTIES it, because the seed is a zero-row replace load.


def _layout_schema(disposition: str) -> Schema:
    schema = Schema("events")
    schema.update_table(
        {
            "name": "orders",
            "write_disposition": disposition,
            "columns": {
                "id": {"name": "id", "data_type": "bigint"},
                "event_date": {"name": "event_date", "data_type": "date", "partition": True},
                "event_time": {"name": "event_time", "data_type": "timestamp", "sort": True},
            },
        }
    )
    return schema


def test_layout_reaches_the_api_on_declaration(monkeypatch) -> None:
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    client = HotdataJobClient(_layout_schema("append"), _config(), hotdata().capabilities())

    client.initialize_storage(truncate_tables=[])

    parts = calls.get("partition_by") or {}
    sorts = calls.get("sorted_by") or {}
    assert [k.column for k in parts.get("orders", [])] == ["event_date"]
    assert [k.column for k in sorts.get("orders", [])] == ["event_time"]


def test_an_append_table_with_a_layout_is_seeded_when_newly_created(monkeypatch) -> None:
    """The constraint that makes this feature dangerous to get wrong: the FIRST
    load into a layout-declaring table must be `replace`, and our append path
    loads with mode="append". Without this seed the table's first load is refused
    outright, turning a working append pipeline into a hard failure."""
    calls: dict = {}
    api_cls = _recording_api_cls(calls)

    class NewTable(api_cls):  # type: ignore[misc,valid-type]
        def ensure_managed_database(self, **kwargs):
            db = super().ensure_managed_database(**kwargs)
            self.newly_declared = {"orders"}  # this run created it
            return db

    monkeypatch.setattr(jc, "HotdataClient", NewTable)
    client = HotdataJobClient(_layout_schema("append"), _config(), hotdata().capabilities())

    client.initialize_storage(truncate_tables=[])

    assert calls.get("loads") == [("orders", "replace", 0)]


def test_an_existing_table_is_never_seeded(monkeypatch) -> None:
    """The dangerous direction. The seed is a zero-row REPLACE, so firing it on a
    table that already holds data would empty it. Only tables this run created
    may be seeded."""
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    client = HotdataJobClient(_layout_schema("append"), _config(), hotdata().capabilities())

    # The recording double reports newly_declared = set(), i.e. nothing created.
    client.initialize_storage(truncate_tables=[])

    assert calls.get("loads") in (None, []), calls.get("loads")


def test_a_new_table_without_a_layout_is_not_seeded(monkeypatch) -> None:
    """No layout means no first-load-must-be-replace constraint, so seeding it
    would be a pointless extra load."""
    calls: dict = {}
    api_cls = _recording_api_cls(calls)

    class NewTable(api_cls):  # type: ignore[misc,valid-type]
        def ensure_managed_database(self, **kwargs):
            db = super().ensure_managed_database(**kwargs)
            self.newly_declared = {"orders"}
            return db

    monkeypatch.setattr(jc, "HotdataClient", NewTable)
    schema = Schema("events")
    schema.update_table(
        {
            "name": "orders",
            "write_disposition": "append",
            "columns": {"id": {"name": "id", "data_type": "bigint"}},
        }
    )
    client = HotdataJobClient(schema, _config(), hotdata().capabilities())

    client.initialize_storage(truncate_tables=[])

    assert calls.get("loads") in (None, []), calls.get("loads")


def test_a_partitioned_upsert_table_is_seeded_then_upserts(monkeypatch) -> None:
    """The powercast shape: partitioned AND keyed, loading by upsert.

    The seed matters more here than for append, not less. The server's rule is
    that the FIRST load into a layout-declaring table must be `replace` — it says
    nothing about append specifically — so an upsert-first table hits it too. Once
    the seed has established the layout, the upsert path proceeds normally.
    """
    calls: dict = {}
    api_cls = _recording_api_cls(calls)

    class NewTable(api_cls):  # type: ignore[misc,valid-type]
        def ensure_managed_database(self, **kwargs):
            db = super().ensure_managed_database(**kwargs)
            self.newly_declared = {"orders"}
            return db

    monkeypatch.setattr(jc, "HotdataClient", NewTable)
    schema = Schema("events")
    schema.update_table(
        {
            "name": "orders",
            "write_disposition": "merge",
            "columns": {
                "id": {"name": "id", "data_type": "bigint", "primary_key": True},
                "event_date": {"name": "event_date", "data_type": "date", "partition": True},
                "event_time": {"name": "event_time", "data_type": "timestamp", "sort": True},
            },
        }
    )
    client = HotdataJobClient(schema, _config(), hotdata().capabilities())

    client.initialize_storage(truncate_tables=[])

    # A keyed, partitioned table still gets its zero-row replace seed — the
    # constraint is about the layout, not about the write disposition.
    assert calls.get("loads") == [("orders", "replace", 0)]
    # And the layout itself reached the API alongside the key.
    assert [k.column for k in (calls.get("partition_by") or {}).get("orders", [])] == [
        "event_date"
    ]
    assert (calls.get("keys") or {}).get("orders") == ["id"]


# --- verify_schema: the pre-declaration guard --------------------------------


def _schema_with_layout(**table_hints) -> Schema:
    schema = Schema("events")
    schema.update_table(
        {
            "name": "readings",
            "write_disposition": "append",
            "columns": {
                "event_time": {"name": "event_time", "data_type": "bigint"},
            },
            **table_hints,
        }
    )
    return schema


def test_verify_schema_rejects_a_layout_on_an_absent_column(monkeypatch) -> None:
    """A partition key naming a column the table does not have can never succeed on
    any retry, so it is terminal rather than a warning."""
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls({}))
    client = HotdataJobClient(
        _schema_with_layout(**{"x-hotdata-partition": [{"column": "nope"}]}),
        _config(),
        hotdata().capabilities(),
    )
    with pytest.raises(DestinationTerminalException, match="nope"):
        client.verify_schema(only_tables=["readings"], new_jobs=[])


def test_verify_schema_passes_a_layout_on_a_present_column(monkeypatch) -> None:
    """Also pins the dlt contract this override depends on: that
    JobClientBase.verify_schema takes only_tables / new_jobs as keywords and returns
    an iterable of table schemas. If either drifts, this fails here rather than at
    load time."""
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls({}))
    client = HotdataJobClient(
        _schema_with_layout(**{"x-hotdata-sort": [{"column": "event_time"}]}),
        _config(),
        hotdata().capabilities(),
    )
    loaded = client.verify_schema(only_tables=["readings"], new_jobs=[])
    assert [t["name"] for t in loaded] == ["readings"]


def test_dlt_calls_verify_schema_before_initialize_storage() -> None:
    """The guard is only worth having if it runs before tables are created. dlt's
    init_client calls verify_schema and then _init_dataset_and_update_schema (which
    calls initialize_storage), so a bad layout is caught before any declaration
    reaches the API. Pinned because the ordering is dlt's, not ours."""
    import inspect

    from dlt.load import utils as load_utils

    source = inspect.getsource(load_utils.init_client)
    assert source.index("verify_schema") < source.index(
        "_init_dataset_and_update_schema"
    ), "dlt now initializes storage before verify_schema; the guard must move"


def test_an_invalid_stored_hint_is_terminal_not_a_bare_valueerror(monkeypatch) -> None:
    """A hint the parsers reject raises LayoutError, which subclasses ValueError and
    so cannot be classified as terminal by dlt. Reachable through a hand-edited
    exported schema, which this destination supports on purpose — so it must fail
    the same clean way a bad column name does."""
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls({}))
    client = HotdataJobClient(
        _schema_with_layout(
            **{"x-hotdata-partition": [{"column": "event_time", "transform": "quarter"}]}
        ),
        _config(),
        hotdata().capabilities(),
    )
    with pytest.raises(DestinationTerminalException, match="quarter"):
        client.verify_schema(only_tables=["readings"], new_jobs=[])


def test_an_invalid_stored_hint_is_terminal_in_initialize_storage(monkeypatch) -> None:
    """The other half of the same guard: _table_layouts sits in initialize_storage,
    outside the block that wraps API errors."""
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls({}))
    client = HotdataJobClient(
        _schema_with_layout(
            **{"x-hotdata-sort": [{"column": "event_time", "direction": "sideways"}]}
        ),
        _config(),
        hotdata().capabilities(),
    )
    with pytest.raises(DestinationTerminalException, match="sideways"):
        client.initialize_storage()


# --- bookkeeping reads and writes ---------------------------------------------


def test_write_schema_skips_a_hash_already_stored(monkeypatch) -> None:
    """One version row per distinct schema. Each row carries a full copy of the
    schema JSON, so a row per load is what made this table grow without bound."""
    store: dict[str, pa.Table] = {}
    client = _client(store, monkeypatch)

    client._write_schema_to_storage()
    assert len(store[VERSION_TABLE_NAME].to_pylist()) == 1

    client._write_schema_to_storage()
    client._write_schema_to_storage()
    assert len(store[VERSION_TABLE_NAME].to_pylist()) == 1

    # A changed schema is a changed hash, which must be recorded.
    client.schema.update_table(
        {"name": "orders", "columns": {"id": {"name": "id", "data_type": "bigint"}}}
    )
    client.schema._bump_version()
    client._write_schema_to_storage()
    rows = store[VERSION_TABLE_NAME].to_pylist()
    assert len(rows) == 2
    assert len({r["version_hash"] for r in rows}) == 2


def test_internal_read_raises_rather_than_reading_as_empty(monkeypatch) -> None:
    """A broken query must not look like "nothing stored".

    If it did, the hash guard above would find no match and write a version row
    on every load — the unbounded growth would come back with nothing to see in
    the logs.
    """
    store: dict[str, pa.Table] = {VERSION_TABLE_NAME: pa.Table.from_pylist([{"a": 1}])}

    class BrokenApi(_make_fake_api_cls(store)):  # type: ignore[misc,valid-type]
        def execute_sql(self, sql: str):
            raise HotdataTerminalError("500: internal error")

    monkeypatch.setattr(jc, "HotdataClient", BrokenApi)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())

    # Mapped to a dlt exception, not raw: dlt reads retryability off these.
    with pytest.raises(DestinationTerminalException):
        client.get_stored_schema()


def test_internal_read_is_empty_while_a_table_awaits_its_first_load(monkeypatch) -> None:
    """A declared-but-never-loaded table is an empty read, not a failure.

    `initialize_storage` declares all three internal tables, so the first read of
    a new database hits exactly this state. The server does not word it as a
    missing relation, so the marker list cannot catch it — the sync probe does.
    Getting this wrong fails the first load against every new database.
    """
    store: dict[str, pa.Table] = {}
    # Verbatim from the API for a declared, unsynced managed table.
    message = (
        "400: Bad Request — {\"error\":{\"code\":\"BAD_REQUEST\",\"message\":\"Managed table "
        "'default.public._dlt_version' is declared but has no data; POST a load "
        "before querying\"}}"
    )
    assert not any(m in message.lower() for m in UNDEFINED_RELATION_MARKERS)

    class DeclaredUnsyncedApi(_make_fake_api_cls(store)):  # type: ignore[misc,valid-type]
        def execute_sql(self, sql: str):
            raise HotdataTerminalError(message)

        def list_managed_tables(self, *, schema):
            return [SimpleNamespace(table=VERSION_TABLE_NAME, synced=False)]

    monkeypatch.setattr(jc, "HotdataClient", DeclaredUnsyncedApi)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())

    assert client.get_stored_schema() is None
    assert client.get_stored_schema_by_hash("whatever") is None


def test_internal_read_is_empty_when_the_table_is_not_there_yet(monkeypatch) -> None:
    store: dict[str, pa.Table] = {}

    class MissingTableApi(_make_fake_api_cls(store)):  # type: ignore[misc,valid-type]
        def execute_sql(self, sql: str):
            raise HotdataTerminalError('table "_dlt_version" not found')

    monkeypatch.setattr(jc, "HotdataClient", MissingTableApi)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())

    assert client.get_stored_schema() is None


def test_complete_load_appends_a_single_row(monkeypatch) -> None:
    """The row is appended, not merged into a re-upload of the whole table."""
    store: dict[str, pa.Table] = {}
    uploaded: list[tuple[str, str, int]] = []
    base = _make_fake_api_cls(store)

    class Recording(base):  # type: ignore[misc,valid-type]
        def load_managed_table(self, table, *, schema, upload_id, mode="replace", key=None):
            uploaded.append((table, mode, self._pending.num_rows))
            return super().load_managed_table(
                table, schema=schema, upload_id=upload_id, mode=mode, key=key
            )

    monkeypatch.setattr(jc, "HotdataClient", Recording)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())

    client.complete_load("load_1")
    client.complete_load("load_2")

    loads_writes = [u for u in uploaded if u[0] == LOADS_TABLE_NAME]
    assert loads_writes == [
        (LOADS_TABLE_NAME, "append", 1),
        (LOADS_TABLE_NAME, "append", 1),
    ]
    assert [r["load_id"] for r in store[LOADS_TABLE_NAME].to_pylist()] == [
        "load_1",
        "load_2",
    ]


def test_state_pruning_keeps_the_newest_rows(monkeypatch) -> None:
    def _state_row(n: int) -> dict:
        return {
            "version": n,
            "engine_version": 1,
            "pipeline_name": "events",
            "state": f"s{n}",
            "created_at": datetime(2024, 1, n, tzinfo=UTC),
            "version_hash": f"h{n}",
            "_dlt_load_id": f"load_{n}",
            "_dlt_id": f"id_{n}",
        }

    store: dict[str, pa.Table] = {
        PIPELINE_STATE_TABLE_NAME: pa.Table.from_pylist([_state_row(n) for n in range(1, 6)])
    }
    client = _client(store, monkeypatch, max_state_files=2)

    client.complete_load("load_5")

    kept = store[PIPELINE_STATE_TABLE_NAME].to_pylist()
    assert sorted(r["_dlt_id"] for r in kept) == ["id_4", "id_5"]


def test_state_pruning_is_off_when_max_state_files_is_zero(monkeypatch) -> None:
    def _state_row(n: int) -> dict:
        return {
            "version": n,
            "engine_version": 1,
            "pipeline_name": "events",
            "state": f"s{n}",
            "created_at": datetime(2024, 1, n, tzinfo=UTC),
            "version_hash": f"h{n}",
            "_dlt_load_id": f"load_{n}",
            "_dlt_id": f"id_{n}",
        }

    store: dict[str, pa.Table] = {
        PIPELINE_STATE_TABLE_NAME: pa.Table.from_pylist([_state_row(n) for n in range(1, 6)])
    }
    client = _client(store, monkeypatch, max_state_files=0)

    client.complete_load("load_5")

    assert len(store[PIPELINE_STATE_TABLE_NAME].to_pylist()) == 5


def test_a_failed_prune_does_not_fail_the_load(monkeypatch) -> None:
    """Retention runs after the load is already complete; it must not undo it."""
    store: dict[str, pa.Table] = {}
    base = _make_fake_api_cls(store)

    class TrimRefused(base):  # type: ignore[misc,valid-type]
        def load_managed_table(self, table, *, schema, upload_id, mode="replace", key=None):
            if table == PIPELINE_STATE_TABLE_NAME:
                raise HotdataTerminalError("500: refused")
            return super().load_managed_table(
                table, schema=schema, upload_id=upload_id, mode=mode, key=key
            )

    store[PIPELINE_STATE_TABLE_NAME] = pa.Table.from_pylist(
        [
            {
                "version": n,
                "engine_version": 1,
                "pipeline_name": "events",
                "state": f"s{n}",
                "created_at": datetime(2024, 1, n, tzinfo=UTC),
                "version_hash": f"h{n}",
                "_dlt_load_id": f"load_{n}",
                "_dlt_id": f"id_{n}",
            }
            for n in range(1, 6)
        ]
    )
    monkeypatch.setattr(jc, "HotdataClient", TrimRefused)
    client = HotdataJobClient(
        Schema("events"), _config(max_state_files=2), hotdata().capabilities()
    )

    client.complete_load("load_5")

    # The load row landed even though the trim could not run, and the state rows
    # are left exactly as they were rather than half-rewritten.
    assert [r["load_id"] for r in store[LOADS_TABLE_NAME].to_pylist()] == ["load_5"]
    assert len(store[PIPELINE_STATE_TABLE_NAME].to_pylist()) == 5


def test_internal_reads_use_the_databases_own_catalog(monkeypatch) -> None:
    """A database created with a catalog override does not answer to `default`.

    Every qualified reference against such a database fails to resolve, and the
    read error used to be swallowed into "no rows" — which turned each bookkeeping
    write into a single-row replace and discarded the history.
    """
    store: dict[str, pa.Table] = {
        VERSION_TABLE_NAME: pa.Table.from_pylist(
            [
                {
                    "version": 1,
                    "engine_version": 1,
                    "inserted_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "schema_name": "events",
                    "version_hash": "h1",
                    "schema": "{}",
                }
            ]
        )
    }
    seen: list[str] = []
    base = _make_fake_api_cls(store)

    class OverriddenCatalog(base):  # type: ignore[misc,valid-type]
        catalog = "mqtt_tf2"

        def execute_sql(self, sql: str):
            seen.append(sql)
            # Only the real catalog resolves; `default` is what the server rejects.
            if '"default"' in sql:
                raise HotdataTerminalError(
                    "table 'default.public._dlt_version' not found"
                )
            return super().execute_sql(sql)

    monkeypatch.setattr(jc, "HotdataClient", OverriddenCatalog)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())

    info = client.get_stored_schema()

    assert info is not None and info.version_hash == "h1"
    assert seen and all('"mqtt_tf2"."public"' in s for s in seen), seen
    assert not any('"default"."public"' in s for s in seen)


def test_the_state_trim_also_qualifies_with_the_real_catalog(monkeypatch) -> None:
    seen: list[str] = []
    base = _make_fake_api_cls({})

    class OverriddenCatalog(base):  # type: ignore[misc,valid-type]
        catalog = "mqtt_tf2"

        def execute_sql(self, sql: str):
            seen.append(sql)
            return super().execute_sql(sql)

    monkeypatch.setattr(jc, "HotdataClient", OverriddenCatalog)
    client = HotdataJobClient(
        Schema("events"), _config(max_state_files=2), hotdata().capabilities()
    )

    client.complete_load("load_1")

    trim_reads = [s for s in seen if PIPELINE_STATE_TABLE_NAME in s]
    assert trim_reads
    assert all('"mqtt_tf2"."public"' in s for s in trim_reads), trim_reads


# --- SQL literals -------------------------------------------------------------
#
# These pin the FORM, not just the behaviour, because no test double can catch a
# wrong one: datafusion-python accepts Postgres's `E'...'` literals, the instant
# database's parser rejects them ("Expected: an expression, found: E'...'"). A
# wrong literal here fails every load and passes every e2e test.


def test_sql_literal_is_a_plain_quoted_string_not_the_postgres_e_form() -> None:
    from dlt.common.data_writers.escape import escape_postgres_literal

    assert jc._sql_literal("events") == "'events'"
    assert not jc._sql_literal("events").startswith("E")
    # dlt's postgres escaper is what this must NOT be: it emits the extended form
    # the engine rejects.
    assert escape_postgres_literal("events") == "E'events'"
    assert jc._sql_literal("events") != escape_postgres_literal("events")
    # ...and the destination capability carries the plain form too, so no dlt path
    # reading the capability can reintroduce E'...'.
    assert hotdata().capabilities().escape_literal("events") == "'events'"


def test_sql_literal_doubles_embedded_quotes() -> None:
    assert jc._sql_literal("it's") == "'it''s'"
    assert jc._sql_literal("a'b'c") == "'a''b''c'"
    # A backslash carries no escape meaning in this engine, so it passes through.
    assert jc._sql_literal("back\\slash") == "'back\\slash'"


def test_sql_literal_refuses_a_non_string() -> None:
    # Every call site passes a schema name, version hash or pipeline name. A
    # silent str() of something else is how a literal stops being escaped.
    for bad in (1, None, ["events"]):
        with pytest.raises(TypeError):
            jc._sql_literal(bad)


def test_read_predicates_carry_plain_literals(monkeypatch) -> None:
    seen: list[str] = []
    base = _make_fake_api_cls({})

    class Recording(base):  # type: ignore[misc,valid-type]
        def execute_sql(self, sql: str):
            seen.append(sql)
            return super().execute_sql(sql)

    monkeypatch.setattr(jc, "HotdataClient", Recording)
    client = HotdataJobClient(Schema("events"), _config(), hotdata().capabilities())

    client.get_stored_schema("events")
    client.get_stored_schema_by_hash("h1")
    client.get_stored_state("p_1")

    assert len(seen) == 3
    assert not any("E'" in s for s in seen), seen
    assert "'events'" in seen[0]
    assert "'h1'" in seen[1]
    assert "'p_1'" in seen[2]


# --- streaming: the job's memory must not grow with the load file ---
#
# dlt can hand the destination a file that decodes to more than the machine
# holds, so the native paths upload the file as it is and the hard-delete split
# reads it a batch at a time.


def _forbid_whole_file_reads(monkeypatch) -> None:
    def refuse(path):
        raise AssertionError(f"read {path} whole into memory")

    monkeypatch.setattr(jc, "read_whole_file", refuse)


def _write(tmp_path, table: pa.Table, *, row_group_size: int | None = None) -> str:
    # RunnableLoadJob parses the file name as table_name.file_id.retry_count.file_format
    path = str(tmp_path / "orders.abc123.0.parquet")
    pq.write_table(table, path, row_group_size=row_group_size)
    return path


def _wide_rows(n: int, *, width: int, flagged_every: int | None = None) -> pa.Table:
    return pa.table(
        {
            "id": list(range(n)),
            "payload": [f"{i:08d}" + "x" * (width - 8) for i in range(n)],
            "_dlt_id": [f"d{i}" for i in range(n)],
            "deleted": [
                flagged_every is not None and i % flagged_every == 0 for i in range(n)
            ],
        }
    )


@pytest.mark.parametrize(
    ("table_schema", "mode"),
    [
        ({"name": "orders", "write_disposition": "append"}, "append"),
        ({"name": "orders", "write_disposition": "replace"}, "append"),
        ({"name": "orders", "write_disposition": "merge", "primary_key": ["id"]}, "upsert"),
    ],
)
def test_native_paths_upload_dlts_file_as_is(tmp_path, monkeypatch, table_schema, mode) -> None:
    _forbid_whole_file_reads(monkeypatch)
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write(tmp_path, _wide_rows(3, width=64).drop_columns(["deleted"]))

    HotdataLoadJob(path, _config(), table_schema).run()

    assert calls["upload_paths"] == [path]  # the file itself, not a rewrite of it
    assert calls["modes"] == [mode]
    assert calls.get("fetches", 0) == 0


def _batches(path: str, target: int) -> list[pa.RecordBatch]:
    with open_parquet(path) as source:
        return list(iter_bounded_batches(source, target_bytes=target))


def test_bounded_batches_never_exceed_max_rows(tmp_path) -> None:
    # 20k rows of one 1 KiB string: dictionary-encoded, so the footer says a few
    # bytes a row. Batches stay at MAX_BATCH_ROWS however narrow the footer is.
    n = 20_000
    payload = pa.DictionaryArray.from_arrays(
        pa.array([0] * n, pa.int32()), pa.array(["y" * 1024])
    ).cast(pa.string())
    table = pa.table({"id": list(range(n)), "payload": payload})
    path = _write(tmp_path, table, row_group_size=5000)
    batches = _batches(path, target=64 << 20)
    assert sum(b.num_rows for b in batches) == n
    assert max(b.num_rows for b in batches) == MAX_BATCH_ROWS


def test_bounded_batches_size_a_wide_row_group_after_a_narrow_one(tmp_path) -> None:
    # A payload that is short in early rows and wide later: the wide row group
    # must be sized from its own width, not from the narrow rows read before it.
    n, width, target = 2000, 16 * 1024, 1 << 20
    schema = pa.schema([("id", pa.int64()), ("payload", pa.string())])
    path = str(tmp_path / "orders.abc123.0.parquet")
    with pq.ParquetWriter(path, schema) as writer:
        writer.write_table(pa.table({"id": range(n), "payload": ["a"] * n}, schema=schema))
        wide = [f"{i:08d}" + "x" * (width - 8) for i in range(n)]
        writer.write_table(pa.table({"id": range(n, 2 * n), "payload": wide}, schema=schema))
    batches = _batches(path, target)
    assert sum(b.num_rows for b in batches) == 2 * n
    assert max(b.nbytes for b in batches) <= 2 * target


def test_bounded_batches_skip_empty_row_groups(tmp_path) -> None:
    schema = pa.schema([("id", pa.int64())])
    path = str(tmp_path / "orders.abc123.0.parquet")
    with pq.ParquetWriter(path, schema) as writer:
        writer.write_table(schema.empty_table())
        writer.write_table(pa.table({"id": [1, 2, 3]}, schema=schema))
    assert [b.num_rows for b in _batches(path, 1 << 20)] == [3]


def test_batched_writer_closes_without_flushing_on_error(tmp_path) -> None:
    from hotdata_dlt_destination.parquet import BatchedWriter

    path = str(tmp_path / "out.parquet")
    schema = pa.schema([("id", pa.int64())])
    with pytest.raises(RuntimeError), BatchedWriter(path, schema, target_bytes=1 << 20) as writer:
        writer.write(pa.record_batch({"id": [1, 2]}, schema=schema))
        raise RuntimeError("boom")
    # Closed and readable, with none of the pending rows written.
    assert pq.read_table(path).num_rows == 0


def test_split_writes_whole_row_groups_from_small_batches(tmp_path) -> None:
    rows, target = 400, 1 << 20
    path = _write(tmp_path, _wide_rows(rows, width=16 * 1024, flagged_every=4), row_group_size=rows)
    live_path, delete_path = str(tmp_path / "live.parquet"), str(tmp_path / "delete.parquet")

    with open_parquet(path) as source:
        live, deleted = split_hard_delete_file(
            source,
            column="deleted",
            key=["id"],
            live_path=live_path,
            delete_path=delete_path,
            target_bytes=target,
        )

    assert (live, deleted) == (300, 100)
    written = pq.ParquetFile(live_path).metadata
    # About 4.7 MiB of live rows into 1 MiB row groups: several, none tiny.
    assert 3 <= written.num_row_groups <= 6
    live_table = pq.read_table(live_path)
    assert live_table.column_names == ["id", "payload", "_dlt_id", "deleted"]
    assert live_table.column("id").to_pylist() == [i for i in range(rows) if i % 4]
    delete_table = pq.read_table(delete_path)
    assert delete_table.column_names == ["id"]  # key columns only
    assert delete_table.column("id").to_pylist() == list(range(0, rows, 4))


@pytest.mark.parametrize(
    ("values", "expected_deleted"),
    [
        # bool: True deletes; False and null do not.
        ([True, False, None] * 700, [i for i in range(2100) if i % 3 == 0]),
        # any other type: not-null deletes.
        (["2026-01-01", None, None] * 700, [i for i in range(2100) if i % 3 == 0]),
    ],
)
def test_split_applies_dlts_flag_rule_across_batches(tmp_path, values, expected_deleted) -> None:
    n = len(values)
    path = _write(tmp_path, pa.table({"id": list(range(n)), "deleted": values}), row_group_size=500)
    with open_parquet(path) as source:
        live, deleted = split_hard_delete_file(
            source,
            column="deleted",
            key=["id"],
            live_path=str(tmp_path / "live.parquet"),
            delete_path=str(tmp_path / "delete.parquet"),
            target_bytes=4096,  # many batches
        )
    assert deleted == len(expected_deleted) and live == n - deleted
    assert pq.read_table(tmp_path / "delete.parquet").column("id").to_pylist() == expected_deleted


def test_all_flagged_delete_falls_back_when_the_server_has_no_key(tmp_path, monkeypatch) -> None:
    # A table from before server-side keys rejects the native delete; the job
    # must fall back to the combine + replace, which drops the flagged keys.
    calls: dict = {"loaded": True}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls, reject_mode="delete"))
    path = _write_parquet(tmp_path, [{"id": 1, "_dlt_id": "x", "deleted": True}])
    HotdataLoadJob(path, _config(), _hd_table()).run()
    assert calls["modes"] == ["delete", "replace"]
    assert calls.get("fetches", 0) == 1


def test_split_refuses_a_key_column_missing_from_the_file(tmp_path, monkeypatch) -> None:
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write(tmp_path, pa.table({"other": [1], "deleted": [True]}))
    with pytest.raises(DestinationTerminalException, match="not in the load file"):
        HotdataLoadJob(path, _config(), _hd_table()).run()


_PEAK_PROBE = """
import sys
import pyarrow as pa
from hotdata_dlt_destination.merge import split_hard_delete_file
from hotdata_dlt_destination.parquet import open_parquet
path = sys.argv[1]
with open_parquet(path) as source:
    split_hard_delete_file(source, column="deleted", key=["id"], live_path=path + ".live",
                           delete_path=path + ".delete", target_bytes=8 << 20)
print(pa.default_memory_pool().max_memory())
"""


def _split_peak(path: str) -> int:
    # A fresh process, so the pool's high-water mark is this split's alone.
    import subprocess
    import sys

    out = subprocess.run(
        [sys.executable, "-c", _PEAK_PROBE, path], capture_output=True, text=True, check=True
    )
    return int(out.stdout.strip())


def test_split_memory_does_not_grow_with_the_file(tmp_path) -> None:
    # Wide unique rows in one row group, the shape a whole-file read OOMs on.
    width = 16 * 1024
    peaks, decoded = [], []
    for rows in (4000, 12000):
        path = str(tmp_path / f"wide{rows}.parquet")
        pq.write_table(_wide_rows(rows, width=width, flagged_every=4), path, row_group_size=rows)
        peaks.append(_split_peak(path))
        decoded.append(rows * width)
    assert peaks[1] < peaks[0] * 1.25, peaks  # tripling the file barely moves the peak
    assert peaks[1] < decoded[1] / 2, (peaks, decoded)


def test_split_memory_is_bounded_for_dictionary_encoded_data(tmp_path) -> None:
    # 400k rows of one 1 KiB string: about 1 MiB on disk and 3 MiB by the
    # footer, but 400 MiB decoded. Sized by the footer alone, a batch would hold
    # far more rows than its decoded width allows.
    n = 400_000
    payload = pa.DictionaryArray.from_arrays(
        pa.array([0] * n, pa.int32()), pa.array(["y" * 1024])
    ).cast(pa.string())
    path = str(tmp_path / "low.parquet")
    flags = [i % 4 == 0 for i in range(n)]
    table = pa.table({"id": list(range(n)), "payload": payload, "deleted": flags})
    pq.write_table(table, path, row_group_size=n)
    assert _split_peak(path) < n * 1024 / 4


def test_hard_delete_load_streams_and_applies(tmp_path, monkeypatch) -> None:
    _forbid_whole_file_reads(monkeypatch)
    store = {"orders": _wide_rows(50, width=16).slice(0, 40)}
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))
    # Rows 0..49 arrive; every third is a delete. Rows 40..49 are new.
    path = _write(tmp_path, _wide_rows(50, width=16, flagged_every=3))

    HotdataLoadJob(path, _config(), _hd_table()).run()

    assert sorted(store["orders"].column("id").to_pylist()) == [i for i in range(50) if i % 3]


def test_hard_delete_with_nothing_flagged_uploads_the_file_itself(tmp_path, monkeypatch) -> None:
    calls: dict = {}
    monkeypatch.setattr(jc, "HotdataClient", _recording_api_cls(calls))
    path = _write(tmp_path, _wide_rows(5, width=16))  # no flagged rows
    HotdataLoadJob(path, _config(), _hd_table()).run()
    assert calls["modes"] == ["upsert"]
    assert calls["upload_paths"] == [path]


@pytest.mark.parametrize(
    ("table_schema", "mode"),
    [
        ({"name": "orders", "write_disposition": "append"}, "append"),
        ({"name": "orders", "write_disposition": "merge", "primary_key": ["id"]}, "upsert"),
    ],
)
def test_empty_file_is_sent_with_one_empty_row_group(
    tmp_path, monkeypatch, table_schema, mode
) -> None:
    # dlt writes an empty file with no row groups; what reaches the server for
    # zero rows stays what this destination has always sent: one empty row group.
    sent: list = []
    calls: dict = {}
    cls = _recording_api_cls(calls)

    class Inspecting(cls):
        def upload_parquet(self, path: str) -> str:
            sent.append(pq.ParquetFile(path).metadata.num_row_groups)
            return super().upload_parquet(path)

    monkeypatch.setattr(jc, "HotdataClient", Inspecting)
    path = str(tmp_path / "orders.abc123.0.parquet")
    schema = pa.schema([("id", pa.int64()), ("_dlt_id", pa.string())])
    pq.ParquetWriter(path, schema).close()
    assert pq.ParquetFile(path).metadata.num_row_groups == 0

    HotdataLoadJob(path, _config(), table_schema).run()

    assert calls["modes"] == [mode]
    assert sent == [1]
    assert calls["upload_paths"] != [path]


def test_client_side_combines_still_read_the_file(tmp_path, monkeypatch) -> None:
    # insert-only has no native mode: it is the one path that reads the file
    # whole, and it must keep working. id 1 exists, so only id 2 is inserted.
    store = {"orders": _wide_rows(2, width=16).drop_columns(["deleted"])}
    monkeypatch.setattr(jc, "HotdataClient", _make_fake_api_cls(store))
    incoming = _wide_rows(3, width=16).drop_columns(["deleted"]).slice(1)
    path = _write(tmp_path, incoming.set_column(1, "payload", pa.array(["new", "new"])))

    table = {
        "name": "orders",
        "write_disposition": "merge",
        "primary_key": ["id"],
        "x-merge-strategy": "insert-only",
    }
    HotdataLoadJob(path, _config(), table).run()

    rows = {r["id"]: r["payload"] for r in store["orders"].to_pylist()}
    assert sorted(rows) == [0, 1, 2]
    assert rows[1] != "new" and rows[2] == "new"  # existing row kept


def test_destination_leaves_file_size_to_dlt() -> None:
    # Splitting a load into several files makes merge results depend on dlt's
    # file order, so the destination does not ask for it.
    assert hotdata().capabilities().recommended_file_size is None
