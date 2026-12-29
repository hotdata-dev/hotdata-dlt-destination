"""Which column types a load may bring to a table that already has the column.

The service keeps a column's type and only widens it, within signed integers,
unsigned integers and floats. Everything else on an existing column is refused,
so a replace load has to be checked before it empties anything.
"""

from __future__ import annotations

import re

import pyarrow as pa

_WIDENING = (
    ("int8", "int16", "int32", "int64"),
    ("uint8", "uint16", "uint32", "uint64"),
    ("float32", "float64"),
)

# The service's table listing spells types the way Arrow displays them.
_LISTED = {
    "Boolean": "boolean",
    **{
        f"{sign}Int{bits}": f"{sign.lower()}int{bits}"
        for sign in ("", "U")
        for bits in (8, 16, 32, 64)
    },
    "Float32": "float32",
    "Float64": "float64",
    "Date32": "date",
    "Date64": "date",
    "Utf8": "varchar",
    "LargeUtf8": "varchar",
    "Utf8View": "varchar",
    "Binary": "blob",
    "LargeBinary": "blob",
    "BinaryView": "blob",
    "FixedSizeBinary(16)": "uuid",
}
_LISTED_DECIMAL = re.compile(r"Decimal(?:128|256)\((\d+), ?(-?\d+)\)")
_LISTED_TIME = re.compile(r"Time(?:32|64)\(\w+\)")
_LISTED_TIMESTAMP = re.compile(r"Timestamp\((ms|[µμ]s|ns)(, .+)?\)")


def _timestamp(unit: str, *, tz: bool) -> str:
    if tz:
        # Only nanoseconds are kept apart; coarser units are stored as microseconds.
        return "timestamptz_ns" if unit == "ns" else "timestamptz"
    return {"ms": "timestamp_ms", "ns": "timestamp_ns"}.get(unit, "timestamp")


def listed_type(name: str) -> str | None:
    """The type behind a name in the service's table listing, None if not known."""
    if name in _LISTED:
        return _LISTED[name]
    if match := _LISTED_DECIMAL.fullmatch(name):
        return f"decimal({match[1]}, {match[2]})"
    if _LISTED_TIME.fullmatch(name):
        return "time"
    if match := _LISTED_TIMESTAMP.fullmatch(name):
        return _timestamp(match[1], tz=bool(match[2]))
    return None


def arrow_type(data_type: pa.DataType) -> str | None:
    """The type a parquet column of ``data_type`` is stored as, None if not known."""
    types = pa.types
    if types.is_dictionary(data_type):
        return arrow_type(data_type.value_type)
    if types.is_boolean(data_type):
        return "boolean"
    if types.is_integer(data_type):
        return str(data_type)
    if types.is_float32(data_type):
        return "float32"
    if types.is_float64(data_type):
        return "float64"
    if types.is_decimal128(data_type) or types.is_decimal256(data_type):
        return f"decimal({data_type.precision}, {data_type.scale})"
    if types.is_date(data_type):
        return "date"
    if types.is_time(data_type):
        return "time"
    if types.is_timestamp(data_type):
        # Parquet has no seconds; they are written as milliseconds.
        unit = "ms" if data_type.unit == "s" else data_type.unit
        return _timestamp(unit, tz=data_type.tz is not None)
    if (
        types.is_string(data_type)
        or types.is_large_string(data_type)
        or types.is_string_view(data_type)
        or types.is_null(data_type)
    ):
        return "varchar"
    if types.is_fixed_size_binary(data_type):
        return "uuid" if data_type.byte_width == 16 else "blob"
    if (
        types.is_binary(data_type)
        or types.is_large_binary(data_type)
        or types.is_binary_view(data_type)
    ):
        return "blob"
    return None


def arrow_types(schema: pa.Schema) -> dict[str, str | None]:
    return {field.name: arrow_type(field.type) for field in schema}


def accepts(stored: str | None, incoming: str | None) -> bool:
    """Would a column of type ``stored`` take ``incoming``?

    True when either type is not known: the service then decides, as it does
    for every load.
    """
    if stored is None or incoming is None or stored == incoming:
        return True
    return any(
        stored in order and incoming in order and order.index(stored) < order.index(incoming)
        for order in _WIDENING
    )


def find_refusals(
    *,
    stored: dict[str, dict[str, str | None]],
    emptied_as: dict[str, dict[str, str | None]],
    files: dict[str, list[dict[str, str | None]]],
) -> list[str]:
    """One line for each column the service would refuse, by table and column.

    ``stored`` holds each table's column types now, ``emptied_as`` the types each
    table to be emptied is given at that point, and ``files`` the types in each
    load file. The files are appended after the emptying, so they must also fit
    the types it leaves behind.
    """
    found: dict[tuple[str, str], str] = {}
    for table in sorted({*emptied_as, *files}):
        now, then = stored.get(table, {}), emptied_as.get(table, {})
        for incoming in (then, *files.get(table, [])):
            for column, kind in incoming.items():
                label = f"table {table!r}: column {column!r}"
                if not accepts(now.get(column), kind):
                    problem = f"{label} can't change type from {now[column]} to {kind}"
                elif not accepts(then.get(column), kind):
                    problem = (
                        f"{label} is {then[column]} in the pipeline schema"
                        f" but {kind} in a load file"
                    )
                else:
                    continue
                found.setdefault((table, column), problem)
    return list(found.values())
