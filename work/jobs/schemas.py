"""Explicit schemas for every raw source, defined once.

Each source is a list of (column, parquet type as pyarrow prints it, Spark
type). The same list builds the Spark read schema AND the expected file-footer
signature that ``contracts.py`` checks, so the two can never disagree.

The types below are what ``work/profiling/schema_probe.py`` found in the real
files, not what the generator source suggests (results are kept in
work/profiling/results/schema_probe_history.txt). No source is ever read with
schema inference or schema merging.
"""

from __future__ import annotations

from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

_STR, _INT, _LONG, _DBL = StringType(), IntegerType(), LongType(), DoubleType()
_TS = TimestampType()
_MONEY = DecimalType(12, 2)

# --- clickstream: two exporters, two schemas ----------------------------------
LEGACY_CLICK = [
    ("event_id", "string", _STR),
    ("session_id", "string", _STR),
    ("customer_id", "int64", _LONG),
    ("product_id", "int32", _INT),
    ("event_type", "string", _STR),
    ("event_ts", "timestamp[us]", _TS),
    ("price_ghs", "double", _DBL),
    ("device", "string", _STR),
    ("city", "string", _STR),
    ("referrer", "string", _STR),
    ("order_id", "string", _STR),
]
PLATFORM_CLICK = [
    ("event_id", "string", _STR),
    ("session_id", "string", _STR),
    ("customer_id", "int64", _LONG),
    ("product_id", "int32", _INT),
    ("event_type", "string", _STR),
    ("event_ts", "timestamp[us, tz=UTC]", _TS),
    ("price_pesewas", "int64", _LONG),
    ("device", "string", _STR),
    ("city", "string", _STR),
    ("referrer", "string", _STR),
    ("order_id", "string", _STR),
    ("app_version", "string", _STR),
]

# --- order lines: customer_id changed from number to text at the platform move --
_ORDER_COMMON_HEAD = [("order_id", "string", _STR), ("line_no", "int32", _INT)]
_ORDER_COMMON_TAIL = [
    ("product_id", "int32", _INT),
    ("quantity", "int32", _INT),
    ("unit_price_ghs", "decimal128(12, 2)", _MONEY),
    ("discount_ghs", "decimal128(12, 2)", _MONEY),
    ("promo_code", "string", _STR),
    ("order_ts", "timestamp[us]", _TS),
    ("channel", "string", _STR),
    ("city", "string", _STR),
    ("status", "string", _STR),
    ("exported_at", "timestamp[us]", _TS),
]
ORDERS_LEGACY = _ORDER_COMMON_HEAD + [("customer_id", "int64", _LONG)] + _ORDER_COMMON_TAIL
ORDERS_PLATFORM = _ORDER_COMMON_HEAD + [("customer_id", "string", _STR)] + _ORDER_COMMON_TAIL

PRODUCTS = [
    ("product_id", "int32", _INT),
    ("product_name", "string", _STR),
    ("category", "string", _STR),
    ("subcategory", "string", _STR),
    ("brand", "string", _STR),
    ("list_price_ghs", "decimal128(12, 2)", _MONEY),
    ("launched_on", "date32[day]", DateType()),
]

# --- the two CSV files (read as text and parsed explicitly afterwards) ---------
# _corrupt_record catches any line that does not fit, so it is visible rather
# than dropped. Header names were read from the files themselves.
PROMOTIONS_CSV = StructType(
    [
        StructField("promo_code", _STR),
        StructField("promo_name", _STR),
        StructField("category", _STR),
        StructField("hero_product_id", _INT),
        StructField("discount_pct", _INT),
        StructField("starts_at_local", _STR),
        StructField("ends_at_local", _STR),
        StructField("_corrupt_record", _STR),
    ]
)
CORRECTIONS_CSV = StructType(
    [
        StructField("order_id", _STR),
        StructField("line_no", _INT),
        StructField("correct_discount_ghs", _MONEY),
        StructField("reason", _STR),
        StructField("raised_on", DateType()),
        StructField("_corrupt_record", _STR),
    ]
)


def struct(spec) -> StructType:
    return StructType([StructField(name, spark_type, True) for name, _, spark_type in spec])


def signature(spec) -> tuple:
    return tuple((name, arrow) for name, arrow, _ in spec)
