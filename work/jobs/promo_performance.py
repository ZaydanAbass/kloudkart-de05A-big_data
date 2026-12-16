"""Per-promotion performance against comparable ordinary windows.

    spark-submit promo_performance.py --dataset history

Reads the curated tables (events, order_lines, products, promotions) and writes
two small tables:

* promotion_windows      every window considered for every promotion, whether it
                         was used as a baseline, and if not, why not;
* promotion_performance  one row per promotion: views, cart adds, purchases,
                         orders, net revenue in the promotion window, the same
                         averaged over its comparable windows, and the lift.

A comparable window is the same clock window on the same weekday, 1..N weeks
before or after (N = KK_BASELINE_WEEKS), which keeps weekday and hour-of-day
effects equal and lets steady growth cancel. It is dropped when it:
  * falls outside the history window,
  * overlaps any promotion in the same category (or an all-category one),
  * is on a dark day (almost no events: the platform cut-over),
  * sits in a different seasonal regime from the promotion (the 1-24 December
    peak and the 1-10 January dip are not ordinary days).

Built-in functions only. Revenue counts lines in KK_REVENUE_STATUSES; the part
of it that is still pending is shown separately.
"""

from __future__ import annotations

import argparse
import time

from config import Settings
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from spark_session import build_session

# Seasonal regimes: (name, first (month, day), last (month, day)). Business
# calendar facts, checked against daily order volumes in data_findings.md.
REGIME_PEAK, REGIME_DIP, REGIME_ORDINARY = "december_peak", "january_dip", "ordinary"


def _regime(day):
    return (
        F.when((F.month(day) == 12) & (F.dayofmonth(day) <= 24), REGIME_PEAK)
        .when((F.month(day) == 1) & (F.dayofmonth(day) <= 10), REGIME_DIP)
        .otherwise(REGIME_ORDINARY)
    )


def build_windows(spark: SparkSession, cfg: Settings) -> DataFrame:
    """Every promotion window plus its candidate comparable windows, flagged."""
    promos = spark.table(cfg.table("promotions"))
    k = cfg.baseline_weeks
    offsets = spark.range(-k, k + 1).select(F.col("id").cast("int").alias("offset_weeks"))
    w = (
        promos.crossJoin(offsets)
        .withColumn("w_start", F.expr("starts_at + make_interval(0, 0, offset_weeks, 0, 0, 0, 0)"))
        .withColumn("w_end", F.expr("ends_at + make_interval(0, 0, offset_weeks, 0, 0, 0, 0)"))
        .select(
            "promo_code",
            "offset_weeks",
            "w_start",
            "w_end",
            F.col("category").alias("w_category"),
            F.col("is_all_categories").alias("w_all"),
            F.col("starts_at").alias("promo_start"),
        )
        .withColumn("w_id", F.concat_ws("/", "promo_code", F.col("offset_weeks").cast("string")))
    )

    # 1. overlap with any promotion in the same category (or an all-category one)
    p = promos.select(
        F.col("promo_code").alias("p_code"),
        F.col("starts_at").alias("p_start"),
        F.col("ends_at").alias("p_end"),
        F.col("category").alias("p_cat"),
        F.col("is_all_categories").alias("p_all"),
    )
    overlapping = (
        w.join(
            p,
            (F.col("p_start") < F.col("w_end"))
            & (F.col("p_end") > F.col("w_start"))
            & (F.col("p_all") | F.col("w_all") | (F.col("p_cat") == F.col("w_category")))
            & (F.col("p_code") != F.col("promo_code")),
            "inner",
        )
        .select("w_id")
        .distinct()
        .withColumn("_overlap", F.lit(True))
    )

    # 2. dark days: far fewer events than a normal day (derived from the data)
    daily = spark.table(cfg.table("events")).groupBy(F.to_date("event_ts").alias("d")).agg(F.count("*").alias("n"))
    median = daily.agg(F.percentile_approx("n", 0.5)).first()[0]
    dark = daily.filter(F.col("n") < cfg.dark_day_fraction * median).select("d").withColumn("_dark", F.lit(True))

    first_day, last_day = F.to_date("w_start"), F.to_date(F.expr("w_end - interval 1 second"))
    flagged = (
        w.join(overlapping, "w_id", "left")
        .join(dark.withColumnRenamed("d", "dark_d"), F.col("dark_d") == first_day, "left")
        .join(
            dark.withColumnRenamed("d", "dark_d2").withColumnRenamed("_dark", "_dark2"),
            F.col("dark_d2") == last_day,
            "left",
        )
        .withColumn("regime", _regime(first_day))
        .withColumn("promo_regime", _regime(F.to_date("promo_start")))
    )
    start, end = F.lit(cfg.history_start).cast("timestamp"), F.lit(cfg.history_end).cast("timestamp")
    return flagged.withColumn(
        "excluded_reason",
        F.when(F.col("offset_weeks") == 0, F.lit(None).cast("string"))
        .when((F.col("w_start") < start) | (F.col("w_end") > end), "outside_history")
        .when(F.col("_overlap").isNotNull(), "overlaps_promotion")
        .when(F.col("_dark").isNotNull() | F.col("_dark2").isNotNull(), "dark_day")
        .when(F.col("regime") != F.col("promo_regime"), "different_seasonal_regime"),
    ).select(
        "w_id",
        "promo_code",
        "offset_weeks",
        "w_start",
        "w_end",
        "w_category",
        "w_all",
        F.col("excluded_reason").isNull().alias("included"),
        "excluded_reason",
    )


def _hours(windows: DataFrame) -> DataFrame:
    """One row per (window, clock hour it touches): the equi-join key for events."""
    last = F.date_trunc("hour", F.expr("w_end - interval 1 second"))
    return windows.select(
        "w_id",
        "w_start",
        "w_end",
        "w_category",
        "w_all",
        F.explode(F.sequence(F.date_trunc("hour", "w_start"), last, F.expr("interval 1 hour"))).alias("hour"),
    )


def event_metrics(spark, cfg, hours: DataFrame) -> DataFrame:
    products = spark.table(cfg.table("products")).select("product_id", F.col("category").alias("p_category"))
    ev = (
        spark.table(cfg.table("events"))
        .filter(F.col("event_type").isin("view", "add_to_cart", "purchase"))
        .join(F.broadcast(products), "product_id", "left")
        .select("event_ts", "event_type", "p_category", F.date_trunc("hour", "event_ts").alias("hour"))
    )
    j = ev.join(F.broadcast(hours), "hour").filter(
        (F.col("event_ts") >= F.col("w_start"))
        & (F.col("event_ts") < F.col("w_end"))
        & (F.col("w_all") | (F.col("p_category") == F.col("w_category")))
    )
    return j.groupBy("w_id").agg(
        F.count(F.when(F.col("event_type") == "view", 1)).alias("views"),
        F.count(F.when(F.col("event_type") == "add_to_cart", 1)).alias("cart_adds"),
        F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchases"),
    )


def order_metrics(spark, cfg, hours: DataFrame) -> DataFrame:
    gross = F.col("quantity") * F.col("unit_price_ghs")
    net = gross - F.col("discount_ghs")
    ln = (
        spark.table(cfg.table("order_lines"))
        .filter(F.col("status").isin(*cfg.revenue_statuses))
        .select(
            "order_id",
            "category",
            "quantity",
            "status",
            "is_bulk_line",
            "order_ts",
            gross.alias("gross"),
            F.col("discount_ghs").alias("disc"),
            net.alias("net"),
            F.date_trunc("hour", "order_ts").alias("hour"),
        )
    )
    j = ln.join(F.broadcast(hours), "hour").filter(
        (F.col("order_ts") >= F.col("w_start"))
        & (F.col("order_ts") < F.col("w_end"))
        & (F.col("w_all") | (F.col("category") == F.col("w_category")))
    )
    return j.groupBy("w_id").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("gross").alias("gross_ghs"),
        F.sum("disc").alias("discount_ghs"),
        F.sum("net").alias("net_revenue_ghs"),
        F.sum(F.when(F.col("status") == "pending", F.col("net"))).alias("pending_ghs"),
        F.sum(F.when(F.col("is_bulk_line"), F.col("net"))).alias("bulk_net_ghs"),
    )


_METRICS = ["views", "cart_adds", "purchases", "orders", "units", "net_revenue_ghs"]


def build_performance(spark: SparkSession, cfg: Settings, windows: DataFrame) -> DataFrame:
    used = windows.filter(F.col("included"))
    hours = _hours(used).cache()
    m = (
        used.select("w_id", "promo_code", "offset_weeks")
        .join(event_metrics(spark, cfg, hours), "w_id", "left")
        .join(order_metrics(spark, cfg, hours), "w_id", "left")
    )
    zero = {c: 0 for c in ("views", "cart_adds", "purchases", "orders", "units")}
    m = m.fillna(zero).fillna(0, ["gross_ghs", "discount_ghs", "net_revenue_ghs", "pending_ghs", "bulk_net_ghs"])
    promo_m = m.filter(F.col("offset_weeks") == 0)
    base = (
        m.filter(F.col("offset_weeks") != 0)
        .groupBy("promo_code")
        .agg(F.count("*").alias("baseline_windows"), *[F.avg(c).alias(f"baseline_{c}") for c in _METRICS])
    )
    p = spark.table(cfg.table("promotions"))
    out = p.join(promo_m, "promo_code", "left").join(base, "promo_code", "left").fillna(0, ["baseline_windows"])

    def lift(c):
        b = F.col(f"baseline_{c}").cast("double")
        return F.when(b > 0, F.round((F.col(c).cast("double") / b - 1) * 100, 1)).alias(
            f"lift_{c.replace('_ghs', '')}_pct"
        )

    return out.select(
        "promo_code",
        "promo_name",
        "category",
        "discount_pct",
        "starts_at",
        "ends_at",
        "views",
        "cart_adds",
        "purchases",
        "orders",
        "units",
        F.col("gross_ghs").cast("decimal(18,2)"),
        F.col("discount_ghs").cast("decimal(18,2)"),
        F.col("net_revenue_ghs").cast("decimal(18,2)"),
        F.col("pending_ghs").cast("decimal(18,2)").alias("of_which_pending_ghs"),
        F.col("bulk_net_ghs").cast("decimal(18,2)").alias("of_which_bulk_lines_ghs"),
        F.round(F.col("purchases") / F.when(F.col("views") > 0, F.col("views")), 4).alias("view_to_buy"),
        "baseline_windows",
        *[F.round(F.col(f"baseline_{c}"), 2).alias(f"baseline_{c}") for c in _METRICS],
        *[lift(c) for c in ("views", "purchases", "orders", "net_revenue_ghs")],
    ).orderBy("starts_at")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session(f"kk-promo-performance-{cfg.dataset}")
    spark.sparkContext.setLogLevel("ERROR")
    print(f"application_id={spark.sparkContext.applicationId}", flush=True)
    t0 = time.time()
    windows = build_windows(spark, cfg).cache()
    windows.writeTo(cfg.table("promotion_windows")).tableProperty("format-version", "2").createOrReplace()
    out = build_performance(spark, cfg, windows)
    out.writeTo(cfg.table("promotion_performance")).tableProperty("format-version", "2").createOrReplace()
    n = spark.table(cfg.table("promotion_performance")).count()
    print(f"promotion_performance: {n} rows in {time.time() - t0:,.1f}s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
