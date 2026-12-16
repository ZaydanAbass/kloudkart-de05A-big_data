"""Transformations from the raw exporters to one curated vocabulary.

Pure DataFrame functions: built-in Spark functions only, no Python or pandas
UDFs anywhere (the lab bans them on the hot path). Each function says which
fact of the data it relies on and where that fact was measured
(work/profiling/results/profile_history.txt).
"""

from __future__ import annotations

from config import Settings
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

MONEY = "decimal(12,2)"

EVENT_TYPES = ("view", "add_to_cart", "search", "wishlist", "purchase")
# The legacy exporter's names for two event types; the other three are shared.
_LEGACY_EVENT_NAMES = {"page_view": "view", "cart_add": "add_to_cart"}

# Order lines carry a whole-hour gateway offset on one channel for part of the
# history. The correction removes whole hours only, so it cannot invent a time.
SHIFT_UNIT_SECONDS = 3600

# --- reject reasons: one name each, used by the jobs, the checks and the docs ---
DUPLICATE_EVENT = "duplicate_event_id"
OUTSIDE_WINDOW = "outside_history_window"
UNKNOWN_EVENT_TYPE = "unknown_event_type"
MISSING_EVENT_ID = "missing_event_id"
SUPERSEDED_LINE = "superseded_by_later_export"
UNKNOWN_PRODUCT = "unknown_product"
BAD_QUANTITY = "non_positive_quantity"
BAD_CUSTOMER = "malformed_customer_id"
DUPLICATE_CORRECTION = "duplicate_correction_row"
ORPHAN_CORRECTION = "correction_without_order_line"


def customer_key(id_col: Column) -> Column:
    """Numeric customer id -> the text id the platform export uses (C0000123).
    Zero and NULL both mean 'anonymous' (the two exporters disagree on which)."""
    return F.when(id_col > 0, F.concat(F.lit("C"), F.lpad(id_col.cast("string"), 7, "0")))


# ---------------------------------------------------------------- events -----
_EVENT_COLUMNS = [
    "event_id",
    "session_id",
    "customer_id",
    "product_id",
    "event_type",
    "event_ts",
    "price_ghs",
    "device",
    "city",
    "referrer",
    "order_id",
    "app_version",
    "source_system",
    "ingest_date",
    "_src_file",
    "_row_index",
]


def events_legacy(df: DataFrame) -> DataFrame:
    names = F.create_map(*[F.lit(x) for kv in _LEGACY_EVENT_NAMES.items() for x in kv])
    return df.select(
        "event_id",
        "session_id",
        customer_key(F.col("customer_id")).alias("customer_id"),
        "product_id",
        F.coalesce(names[F.col("event_type")], F.col("event_type")).alias("event_type"),
        # naive timestamps; Ghana is UTC all year, confirmed by the 48 s median
        # gap between an unshifted order and its purchase event
        "event_ts",
        F.round("price_ghs", 2).cast(MONEY).alias("price_ghs"),
        "device",
        "city",
        "referrer",
        "order_id",
        F.lit(None).cast("string").alias("app_version"),
        F.lit("legacy").alias("source_system"),
        F.lit(None).cast("date").alias("ingest_date"),
        "_src_file",
        "_row_index",
    ).select(*_EVENT_COLUMNS)


def events_platform(df: DataFrame) -> DataFrame:
    return df.select(
        "event_id",
        "session_id",
        customer_key(F.col("customer_id")).alias("customer_id"),
        "product_id",
        "event_type",
        "event_ts",
        (F.col("price_pesewas") / 100).cast(MONEY).alias("price_ghs"),
        "device",
        "city",
        "referrer",
        "order_id",
        "app_version",
        F.lit("platform").alias("source_system"),
        F.to_date(F.regexp_extract("_src_file", r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)).alias("ingest_date"),
        "_src_file",
        "_row_index",
    ).select(*_EVENT_COLUMNS)


def flag_events(df: DataFrame, cfg: Settings) -> DataFrame:
    """Adds ``reject_reason`` (NULL = keep). Of several copies of one event_id
    the earliest-arrived copy is kept, so a re-sent file can never replace the
    original, whatever the file is called."""
    first_arrival = Window.partitionBy("event_id").orderBy(
        F.col("ingest_date").asc_nulls_first(), F.col("_src_file").asc()
    )
    start, end = F.lit(cfg.history_start).cast("timestamp"), F.lit(cfg.history_end).cast("timestamp")
    return df.withColumn("_rn", F.row_number().over(first_arrival)).withColumn(
        "reject_reason",
        F.when(F.col("event_id").isNull(), MISSING_EVENT_ID)
        .when(~F.col("event_type").isin(*EVENT_TYPES), UNKNOWN_EVENT_TYPE)
        .when(F.col("_rn") > 1, DUPLICATE_EVENT)
        .when((F.col("event_ts") < start) | (F.col("event_ts") >= end), OUTSIDE_WINDOW),
    )


def duplicate_losers(norm: DataFrame) -> DataFrame:
    """The extra copies of duplicated event ids, named as (file, row position).

    Same rule as ``flag_events`` (the earliest-arrived copy wins) but computed on a
    narrow projection, so the shuffle carries a few bytes per row instead of the
    whole event. The result is tiny (the duplicates only) and is meant to be
    broadcast."""
    first = Window.partitionBy("event_id").orderBy(
        F.col("ingest_date").asc_nulls_first(), F.col("_src_file").asc(), F.col("_row_index").asc()
    )
    return (
        norm.select("event_id", "ingest_date", "_src_file", "_row_index")
        .withColumn("_rn", F.row_number().over(first))
        .filter(F.col("_rn") > 1)
        .select("_src_file", "_row_index", F.lit(True).alias("_loser"))
    )


def event_rejects_once(norm: DataFrame, cfg: Settings) -> DataFrame:
    """Every event row to leave out, with its reason, computed in ONE pass over a
    narrow projection: (file, row position) names the row, the reason follows the
    same precedence as ``flag_events``. The result is tiny (about 0.4% of the rows),
    is cached once, and then serves both the anti join that builds the curated table
    and the rejects table, so the raw files are not scanned a third time for rejects."""
    first = Window.partitionBy("event_id").orderBy(
        F.col("ingest_date").asc_nulls_first(), F.col("_src_file").asc(), F.col("_row_index").asc()
    )
    start, end = F.lit(cfg.history_start).cast("timestamp"), F.lit(cfg.history_end).cast("timestamp")
    return (
        norm.select("event_id", "event_type", "event_ts", "ingest_date", "_src_file", "_row_index")
        .withColumn("_rn", F.row_number().over(first))
        .withColumn(
            "reject_reason",
            F.when(F.col("event_id").isNull(), MISSING_EVENT_ID)
            .when(~F.col("event_type").isin(*EVENT_TYPES), UNKNOWN_EVENT_TYPE)
            .when(F.col("_rn") > 1, DUPLICATE_EVENT)
            .when((F.col("event_ts") < start) | (F.col("event_ts") >= end), OUTSIDE_WINDOW),
        )
        .filter(F.col("reject_reason").isNotNull())
        .select("_src_file", "_row_index", "event_id", "event_ts", "reject_reason")
    )


def flag_events_with_losers(df: DataFrame, losers: DataFrame, cfg: Settings) -> DataFrame:
    """``reject_reason`` as in ``flag_events``, using a broadcast join to the
    pre-computed duplicate copies instead of a window over the whole table."""
    start, end = F.lit(cfg.history_start).cast("timestamp"), F.lit(cfg.history_end).cast("timestamp")
    return df.join(F.broadcast(losers), ["_src_file", "_row_index"], "left").withColumn(
        "reject_reason",
        F.when(F.col("event_id").isNull(), MISSING_EVENT_ID)
        .when(~F.col("event_type").isin(*EVENT_TYPES), UNKNOWN_EVENT_TYPE)
        .when(F.col("_loser").isNotNull(), DUPLICATE_EVENT)
        .when((F.col("event_ts") < start) | (F.col("event_ts") >= end), OUTSIDE_WINDOW),
    )


# ---------------------------------------------------------------- orders -----
_ORDER_COMMON = [
    "order_id",
    "line_no",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_recorded_ghs",
    "promo_code",
    "order_ts_recorded",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
    "_src_file",
]


def _order_select(df: DataFrame, customer: Column) -> DataFrame:
    return df.select(
        "order_id",
        "line_no",
        customer.alias("customer_id"),
        "product_id",
        "quantity",
        "unit_price_ghs",
        F.col("discount_ghs").alias("discount_recorded_ghs"),
        "promo_code",
        F.col("order_ts").alias("order_ts_recorded"),
        "channel",
        "city",
        "status",
        "exported_at",
        F.to_date(F.regexp_extract("_src_file", r"export_date=(\d{4}-\d{2}-\d{2})", 1)).alias("export_date"),
        "_src_file",
    ).select(*_ORDER_COMMON)


def orders_legacy(df: DataFrame) -> DataFrame:
    return _order_select(df, customer_key(F.col("customer_id")))


def orders_platform(df: DataFrame) -> DataFrame:
    return _order_select(df, F.col("customer_id"))


def purchase_times(events: DataFrame) -> DataFrame:
    """First purchase-event time of each order: the independent clock the order
    time is checked against."""
    return (
        events.filter(F.col("event_type") == "purchase").groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts"))
    )


def flag_orders(orders: DataFrame, purchases: DataFrame, products: DataFrame, cfg: Settings) -> DataFrame:
    """Adds order_ts, order_ts_shift_hours, category and ``reject_reason``.

    The hour offset is measured per order, not assumed: an order recorded N whole
    hours after its own purchase event has N hours removed. Orders with no
    purchase event keep their recorded time (none exist in the current history;
    the checks do not count them yet, so a future one would not show up: backlog)."""
    latest = Window.partitionBy("order_id", "line_no").orderBy(
        F.col("exported_at").desc(), F.col("export_date").desc(), F.col("_src_file").desc()
    )
    gap_s = F.col("order_ts_recorded").cast("long") - F.col("purchase_ts").cast("long")
    hours = (
        F.when(F.col("purchase_ts").isNotNull(), F.greatest(F.floor(gap_s / SHIFT_UNIT_SECONDS), F.lit(0)))
        .otherwise(0)
        .cast("int")
    )
    start, end = F.lit(cfg.history_start).cast("timestamp"), F.lit(cfg.history_end).cast("timestamp")
    return (
        orders.withColumn("_rn", F.row_number().over(latest))
        .join(purchases, "order_id", "left")
        .join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
        .withColumn("order_ts_shift_hours", hours)
        .withColumn("order_ts", F.expr("order_ts_recorded - make_interval(0, 0, 0, 0, order_ts_shift_hours, 0, 0)"))
        .withColumn(
            "reject_reason",
            F.when(F.col("_rn") > 1, SUPERSEDED_LINE)
            .when(F.col("category").isNull(), UNKNOWN_PRODUCT)
            .when(F.col("quantity") <= 0, BAD_QUANTITY)
            .when(~F.coalesce(F.col("customer_id").rlike(r"^C\d{7}$"), F.lit(False)), BAD_CUSTOMER)
            .when((F.col("order_ts") < start) | (F.col("order_ts") >= end), OUTSIDE_WINDOW),
        )
    )


def order_lines_out(flagged: DataFrame, cfg: Settings, corrections: DataFrame | None = None) -> DataFrame:
    """Curated order lines. ``corrections`` (Finance's de-duplicated list) is
    given when the table already exists, so a re-built month carries its
    corrected discounts in the same commit instead of passing through a state
    where they are missing. On the very first build it is absent and the
    corrections step applies them as a separate, visible commit."""
    lines = flagged.filter(F.col("reject_reason").isNull())
    if corrections is not None:
        lines = lines.join(
            corrections.select(
                "order_id", "line_no", "correct_discount_ghs", F.col("reason").alias("correction_reason")
            ),
            ["order_id", "line_no"],
            "left",
        )
    else:
        lines = lines.withColumn("correct_discount_ghs", F.lit(None).cast(MONEY)).withColumn(
            "correction_reason", F.lit(None).cast("string")
        )
    return lines.select(
        "order_id",
        "line_no",
        "customer_id",
        "product_id",
        "category",
        "quantity",
        "unit_price_ghs",
        "discount_recorded_ghs",
        F.coalesce("correct_discount_ghs", "discount_recorded_ghs").alias("discount_ghs"),
        "correction_reason",
        "promo_code",
        "order_ts",
        "order_ts_recorded",
        "order_ts_shift_hours",
        "channel",
        "city",
        "status",
        "exported_at",
        F.col("export_date").alias("source_export_date"),
        (F.col("quantity") >= cfg.bulk_min_qty).alias("is_bulk_line"),
    )


# ----------------------------------------------------------- reference -------
def promotions_out(df: DataFrame) -> DataFrame:
    """Times in the file are Ghana local time, which equals UTC all year."""
    fmt = "yyyy-MM-dd HH:mm"
    return df.select(
        "promo_code",
        "promo_name",
        "category",
        "hero_product_id",
        "discount_pct",
        F.to_timestamp("starts_at_local", fmt).alias("starts_at"),
        F.to_timestamp("ends_at_local", fmt).alias("ends_at"),
        (F.col("category") == "ALL").alias("is_all_categories"),
    )


def rejects_out(flagged: DataFrame, source: str, key: Column, month_of: str, run_id: str) -> DataFrame:
    return flagged.filter(F.col("reject_reason").isNotNull()).select(
        F.lit(source).alias("source"),
        key.alias("row_key"),
        F.col("reject_reason").alias("reason"),
        F.date_format(month_of, "yyyy-MM").alias("scope_month"),
        F.col("_src_file").alias("src_file"),
        F.lit(run_id).alias("run_id"),
    )
