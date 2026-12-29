"""A replace load whose column types the service would refuse must stop before any
table is emptied. Real dlt pipelines against the in-memory backend, which applies
the service's type rule."""

from __future__ import annotations

from decimal import Decimal

import dlt
import pyarrow as pa
import pytest
from dlt.common.pipeline import LoadInfo
from dlt.pipeline.exceptions import PipelineStepFailed
from hotdata.exceptions import ApiException
from test_e2e_inmemory import _dest
from test_e2e_inmemory import backend as backend

import hotdata_dlt_destination.job_client as jc

SMALL = pa.decimal128(11, 10)
LARGE = pa.decimal128(12, 10)


def _prices(kind: pa.DataType, *values: object) -> pa.Table:
    return pa.table({"id": pa.array(range(len(values))), "price": pa.array(values, type=kind)})


def _price(kind: pa.DataType, value: str) -> pa.Table:
    return _prices(kind, Decimal(value))


def _names(*values: str) -> pa.Table:
    return pa.table({"id": pa.array(range(len(values))), "name": pa.array(values)})


def _resource(name: str, *tables: pa.Table, disposition: str = "replace"):
    @dlt.resource(name=name, write_disposition=disposition)
    def rows():
        yield from tables

    return rows()


@pytest.fixture
def pipe(backend, tmp_path):
    return dlt.pipeline(
        pipeline_name="p_types",
        destination=_dest("db", [], "replace"),
        dataset_name="public",
        pipelines_dir=str(tmp_path),
    )


@pytest.fixture
def one_file_per_table(monkeypatch):
    """Each yielded arrow table becomes its own load file."""
    monkeypatch.setenv("DATA_WRITER__FILE_MAX_ITEMS", "1")
    monkeypatch.setenv("DATA_WRITER__BUFFER_MAX_ITEMS", "1")


def _run(pipe, *resources) -> LoadInfo:
    return pipe.run(list(resources))


def _refusal(pipe, *resources) -> str:
    with pytest.raises(PipelineStepFailed) as failure:
        _run(pipe, *resources)
    return str(failure.value.__context__ or failure.value)


def _count(backend, table: str) -> int:
    return len(backend.rows("db", table))


def test_refused_type_leaves_every_table_of_the_load_alone(backend, pipe):
    _run(
        pipe,
        _resource("customers", _names("ann", "bob")),
        _resource("orders", _price(SMALL, "9.5")),
        _resource("regions", _names("eu")),
    )

    error = _refusal(
        pipe,
        _resource("customers", _names("ann", "bob", "cy")),
        _resource("orders", _price(LARGE, "10.5")),
        _resource("regions", _names("eu", "us")),
    )

    assert _count(backend, "customers") == 2
    assert _count(backend, "regions") == 1
    assert backend.rows("db", "orders")[0]["price"] == Decimal("9.5")
    assert error.startswith(
        "table 'orders': column 'price' can't change type from decimal(11, 10) to decimal(12, 10)."
    )
    assert "No table data was changed" in error


@pytest.mark.parametrize("stored", [SMALL, LARGE])
@pytest.mark.parametrize("files", [(SMALL, LARGE), (LARGE, SMALL)])
def test_files_of_different_types_leave_the_table_alone(
    backend, pipe, one_file_per_table, stored, files
):
    _run(pipe, _resource("wide", _price(stored, "2.5")))

    error = _refusal(pipe, _resource("wide", *(_price(kind, "3.5") for kind in files)))

    assert [r["price"] for r in backend.rows("db", "wide")] == [Decimal("2.5")]
    assert "table 'wide': column 'price'" in error
    assert "decimal(11, 10)" in error and "decimal(12, 10)" in error
    assert "No table data was changed" in error


def test_new_column_with_two_types_leaves_the_other_tables_alone(backend, pipe, one_file_per_table):
    _run(pipe, _resource("customers", _names("ann")), _resource("orders", _names("x")))

    error = _refusal(
        pipe,
        _resource("customers", _names("bob")),
        _resource("orders", _price(SMALL, "1.5"), _price(LARGE, "10.5")),
    )

    assert backend.rows("db", "customers")[0]["name"] == "ann"
    assert _count(backend, "orders") == 1
    assert "table 'orders': column 'price'" in error


def test_append_table_in_the_same_load_is_checked_too(backend, pipe):
    _run(
        pipe,
        _resource("customers", _names("ann")),
        _resource("events", _price(SMALL, "1.5"), disposition="append"),
    )

    error = _refusal(
        pipe,
        _resource("customers", _names("bob")),
        _resource("events", _price(LARGE, "10.5"), disposition="append"),
    )

    assert backend.rows("db", "customers")[0]["name"] == "ann"
    assert _count(backend, "events") == 1
    assert "table 'events': column 'price'" in error


def test_child_table_is_checked_by_its_own_name(backend, pipe):
    def orders(total: object):
        return dlt.resource(
            [{"id": 1, "Line Items": [{"Unit Total": total}]}],
            name="Orders",
            write_disposition="replace",
            columns={"id": {"data_type": "bigint"}},
        )

    _run(pipe, orders(5))
    stored = backend.tables[("db", "public", "orders__line_items")]
    # As if the column had been created with another type.
    backend.tables[("db", "public", "orders__line_items")] = stored.set_column(
        stored.schema.get_field_index("unit_total"), "unit_total", pa.array(["5"])
    )

    error = _refusal(pipe, orders(6))

    assert _count(backend, "orders") == 1
    assert _count(backend, "orders__line_items") == 1
    assert (
        "table 'orders__line_items': column 'unit_total' can't change type"
        " from varchar to int64" in error
    )


@pytest.mark.parametrize(
    ("stored", "incoming"),
    [(pa.int32(), pa.int64()), (pa.float32(), pa.float64()), (SMALL, SMALL)],
)
def test_types_the_service_accepts_still_load(backend, pipe, stored, incoming):
    _run(pipe, _resource("orders", _prices(incoming, 1)))
    # dlt widens on the way in, so set the stored type directly.
    backend.tables[("db", "public", "orders")] = _prices(stored, 1)

    _run(pipe, _resource("orders", _prices(incoming, 2, 3)))

    assert [r["price"] for r in backend.rows("db", "orders")] == [2, 3]


def test_new_and_missing_columns_still_load(backend, pipe):
    _run(pipe, _resource("orders", _prices(pa.int64(), 1)))
    _run(pipe, _resource("orders", _names("a")), _resource("fresh", _names("b")))

    assert backend.rows("db", "orders")[0]["name"] == "a"
    assert _count(backend, "fresh") == 1


def test_only_loads_that_empty_a_table_read_the_stored_types(backend, pipe):
    _run(pipe, _resource("events", _names("a"), disposition="append"))
    assert backend.listing_reads == 0

    _run(pipe, _resource("orders", _names("a")), _resource("regions", _names("a")))
    assert backend.listing_reads == 1


def test_unreadable_types_do_not_stop_the_load(backend, pipe):
    _run(pipe, _resource("orders", _names("a")))
    backend.listing_error = ApiException(status=403, reason="forbidden")

    _run(pipe, _resource("orders", _names("a", "b")))

    assert _count(backend, "orders") == 2


def test_late_refusal_says_which_tables_may_be_empty(backend, pipe):
    """With the types unreadable the service refuses after a table was emptied."""
    _run(
        pipe,
        _resource("customers", _names("ann")),
        _resource("orders", _price(SMALL, "9.5")),
    )
    backend.listing_error = ApiException(status=403, reason="forbidden")

    changed = (
        _resource("customers", _names("bob")),
        _resource("orders", _price(LARGE, "10.5")),
    )
    error = _refusal(pipe, *changed)

    assert _count(backend, "customers") == 0
    assert error.startswith("table 'orders': column 'price' can't change type")
    assert "unchanged" not in error
    assert "may be empty or incomplete: customers." in error

    # The package is still pending. A resumed load can read the types again, and
    # must not claim that nothing changed.
    backend.listing_error = None
    with pytest.raises(PipelineStepFailed) as failure:
        pipe.load()
    resumed = str(failure.value.__context__)
    assert "table 'orders': column 'price' can't change type" in resumed
    assert "No table data was changed" not in resumed
    assert "may be empty or incomplete: customers." in resumed


def test_refused_load_job_leads_with_the_cause(backend, pipe, one_file_per_table, monkeypatch):
    """A type can still change between the check and the load jobs."""
    _run(pipe, _resource("wide", _price(LARGE, "2.5")))
    monkeypatch.setattr(jc, "find_refusals", lambda **_: [])

    with pytest.raises(PipelineStepFailed) as failure:
        _run(pipe, _resource("wide", _price(SMALL, "3.5"), _price(LARGE, "10.5")))
    error = str(failure.value.__context__)

    assert "failed terminally with message: table 'wide': column 'price' can't change" in error
    assert "may be empty or incomplete: wide." in error
    assert "unchanged" not in error
