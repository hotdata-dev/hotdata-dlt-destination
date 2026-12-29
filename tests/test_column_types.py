from __future__ import annotations

import pyarrow as pa
import pytest

from hotdata_dlt_destination.column_types import accepts, arrow_type, listed_type

# Each stored type: how the service lists it, and every type below that it takes.
# Recorded from the service by loading each pair with replace and with append.
TYPES = {
    "bool": pa.bool_(),
    "i8": pa.int8(),
    "i16": pa.int16(),
    "i32": pa.int32(),
    "i64": pa.int64(),
    "u8": pa.uint8(),
    "u32": pa.uint32(),
    "u64": pa.uint64(),
    "f32": pa.float32(),
    "f64": pa.float64(),
    "date32": pa.date32(),
    "date64": pa.date64(),
    "time_us": pa.time64("us"),
    "time_ms": pa.time32("ms"),
    "ts_s": pa.timestamp("s"),
    "ts_ms": pa.timestamp("ms"),
    "ts_us": pa.timestamp("us"),
    "ts_ns": pa.timestamp("ns"),
    "tz_ms": pa.timestamp("ms", "UTC"),
    "tz_us": pa.timestamp("us", "UTC"),
    "tz_us_ny": pa.timestamp("us", "America/New_York"),
    "tz_ns": pa.timestamp("ns", "UTC"),
    "str": pa.string(),
    "large_str": pa.large_string(),
    "dict": pa.dictionary(pa.int32(), pa.string()),
    "null": pa.null(),
    "bin": pa.binary(),
    "bin16": pa.binary(16),
    "bin8": pa.binary(8),
    "dec11_10": pa.decimal128(11, 10),
    "dec12_10": pa.decimal128(12, 10),
    "dec38_9": pa.decimal128(38, 9),
    "dec50_10": pa.decimal256(50, 10),
}
DATES, TIMES = {"date32", "date64"}, {"time_us", "time_ms"}
MILLIS, ZONED = {"ts_s", "ts_ms"}, {"tz_ms", "tz_us", "tz_us_ny"}
TEXT, BYTES = {"str", "large_str", "dict", "null"}, {"bin", "bin8"}
SERVICE = {
    "bool": ("Boolean", {"bool"}),
    "i8": ("Int8", {"i8", "i16", "i32", "i64"}),
    "i16": ("Int16", {"i16", "i32", "i64"}),
    "i32": ("Int32", {"i32", "i64"}),
    "i64": ("Int64", {"i64"}),
    "u8": ("UInt8", {"u8", "u32", "u64"}),
    "u32": ("UInt32", {"u32", "u64"}),
    "u64": ("UInt64", {"u64"}),
    "f32": ("Float32", {"f32", "f64"}),
    "f64": ("Float64", {"f64"}),
    "date32": ("Date32", DATES),
    "time_us": ("Time64(µs)", TIMES),
    "ts_ms": ("Timestamp(ms)", MILLIS),
    "ts_us": ("Timestamp(µs)", {"ts_us"}),
    "ts_ns": ("Timestamp(ns)", {"ts_ns"}),
    "tz_us": ('Timestamp(µs, "UTC")', ZONED),
    "tz_ns": ('Timestamp(ns, "UTC")', {"tz_ns"}),
    "str": ("Utf8View", TEXT),
    "bin": ("BinaryView", BYTES),
    "bin16": ("FixedSizeBinary(16)", {"bin16"}),
    "dec11_10": ("Decimal128(11, 10)", {"dec11_10"}),
    "dec12_10": ("Decimal128(12, 10)", {"dec12_10"}),
    "dec38_9": ("Decimal128(38, 9)", {"dec38_9"}),
    "dec50_10": ("Decimal256(50, 10)", {"dec50_10"}),
}


@pytest.mark.parametrize("stored", SERVICE)
def test_accepts_exactly_what_the_service_accepts(stored):
    listed, taken = SERVICE[stored]
    assert listed_type(listed) == arrow_type(TYPES[stored])
    assert {name for name, t in TYPES.items() if accepts(listed_type(listed), arrow_type(t))} == (
        taken
    )


@pytest.mark.parametrize("listed", ["List(Int64)", "Struct(a: Int64)", "Something(1)"])
def test_unknown_types_are_left_to_the_service(listed):
    assert accepts(listed_type(listed), "int64")
    assert accepts("int64", arrow_type(pa.list_(pa.int64())))


def test_decimal_width_does_not_matter():
    assert accepts("decimal(11, 10)", arrow_type(pa.decimal256(11, 10)))
