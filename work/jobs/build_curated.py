"""Rebuild the curated Kloud Kart Iceberg tables from the raw exports.

    spark-submit build_curated.py --dataset history                 # full rebuild
    spark-submit build_curated.py --dataset history --month 2026-02 # one month

Steps (default: all, in this order): dims, events, order_lines, corrections, checks.
Every write goes through the run ledger; the order lines are audited on a side branch before
they are published (gate.py). Re-running a step with the same input
leaves the tables unchanged: a full rebuild overwrites the whole table in one
commit, a month run overwrites exactly that month's rows in one commit.

Settings come from environment variables (config.py); the only values on the
command line are the dataset, the month and the steps.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
import time

import checks
import gate
import normalise as N
import sources
import tables
import tuning
from config import Settings
from ledger import Ledger
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from spark_session import build_session

STEPS = ("dims", "events", "order_lines", "corrections", "checks")


def _write_options() -> dict:
    """Per-write Iceberg options switched on by tuning experiments."""
    opts = {}
    if tuning.enabled("dist-none"):
        opts["distribution-mode"] = "none"
    if tuning.enabled("snappy"):
        opts["compression-codec"] = "snappy"
    return opts


def _month_filter(col: str, month: str | None):
    if not month:
        return F.lit(True)
    lo, hi = sources.month_bounds(month)
    return (F.col(col) >= F.lit(lo.isoformat()).cast("timestamp")) & (
        F.col(col) < F.lit(hi.isoformat()).cast("timestamp")
    )


def _replace(df: DataFrame, table: str, condition, **options) -> None:
    """Replace the rows matching ``condition`` with ``df`` in one commit."""
    writer = df.writeTo(table)
    for key, value in options.items():
        writer = writer.option(key, value)
    writer.overwrite(condition)


def _replace_rejects(spark, cfg, df: DataFrame, source: str, month: str | None) -> None:
    cond = F.col("source") == source
    if month:
        cond = cond & (F.col("scope_month") == month)
    _replace(df, cfg.table("rejects"), cond)


def _rows_in(spark, table: str, cond) -> int:
    return spark.table(table).filter(cond).count()


def _before_after(spark, table: str, cond, before: int, month: str | None) -> str | None:
    """For a month run: rows in the month before and after, so a re-run that
    changed anything is visible in the ledger and the log."""
    if not month:
        return None
    after = _rows_in(spark, table, cond)
    msg = f"month {month}: {before} -> {after} rows"
    print(f"  {msg}", flush=True)
    return msg


# ------------------------------------------------------------------- steps ---
def step_dims(spark, cfg, ledger, run_id, month):
    with ledger.step("products", cfg.table("products")) as r:
        df = sources.read_products(spark, cfg).drop("_src_file")
        df.writeTo(cfg.table("products")).tableProperty("format-version", "2").createOrReplace()
        r["rows"] = spark.table(cfg.table("products")).count()
    with ledger.step("promotions", cfg.table("promotions")) as r:
        df = N.promotions_out(sources.read_promotions(spark, cfg))
        df.writeTo(cfg.table("promotions")).tableProperty("format-version", "2").createOrReplace()
        r["rows"] = spark.table(cfg.table("promotions")).count()


def step_events(spark, cfg, ledger, run_id, month):
    legacy, platform = sources.read_clickstream(spark, cfg, month=month)
    parts = [f(d) for f, d in ((N.events_legacy, legacy), (N.events_platform, platform)) if d is not None]
    if not parts:
        raise SystemExit(f"no clickstream files in scope for month {month}")
    norm = parts[0] if len(parts) == 1 else parts[0].unionByName(parts[1])
    if month:  # scope by event time: late arrivals are in the folders read above
        norm = norm.filter(_month_filter("event_ts", month))
    losers = rejected = None
    if tuning.enabled("rejects-once"):
        rejected = N.event_rejects_once(norm, cfg).cache()
        print(f"  rows to leave out found once: {rejected.count():,}", flush=True)
        flagged = None
    elif tuning.enabled("single-pass"):
        losers = N.duplicate_losers(norm).cache()
        print(f"  duplicate copies found once: {losers.count():,}", flush=True)
        flagged = N.flag_events_with_losers(norm, losers, cfg)
    else:
        flagged = N.flag_events(norm, cfg)
    cond = _month_filter("event_ts", month)
    before = _rows_in(spark, cfg.table("events"), cond)
    with ledger.step("events", cfg.table("events")) as r:
        wide = (
            norm.join(F.broadcast(rejected.select("_src_file", "_row_index")), ["_src_file", "_row_index"], "left_anti")
            if rejected is not None
            else flagged.filter(F.col("reject_reason").isNull())
        )
        keep = wide.select(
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
        )
        _replace(keep, cfg.table("events"), cond, **_write_options())
        r["rows"] = spark.table(cfg.table("events")).count()
        r["message"] = _before_after(spark, cfg.table("events"), cond, before, month)
    with ledger.step("events_rejects", cfg.table("rejects")) as r:
        if rejected is not None:
            rej = rejected.select(
                F.lit("events").alias("source"),
                F.col("event_id").alias("row_key"),
                F.col("reject_reason").alias("reason"),
                F.date_format("event_ts", "yyyy-MM").alias("scope_month"),
                F.col("_src_file").alias("src_file"),
                F.lit(run_id).alias("run_id"),
            )
        else:
            rej = N.rejects_out(flagged, "events", F.col("event_id"), "event_ts", run_id)
        _replace_rejects(spark, cfg, rej, "events", month)
        r["rows"] = spark.table(cfg.table("rejects")).filter(F.col("source") == "events").count()
    for cached in (losers, rejected):
        if cached is not None:
            cached.unpersist()


def step_order_lines(spark, cfg, ledger, run_id, month):
    legacy, platform = sources.read_orders(spark, cfg, month=month)
    parts = [f(d) for f, d in ((N.orders_legacy, legacy), (N.orders_platform, platform)) if d is not None]
    orders = parts[0] if len(parts) == 1 else parts[0].unionByName(parts[1])
    ev = spark.table(cfg.table("events"))
    if month:  # a purchase event sits within hours of its order
        lo, hi = sources.month_bounds(month)
        ev = ev.filter(
            (F.col("event_ts") >= F.lit((lo - dt.timedelta(days=1)).isoformat()).cast("timestamp"))
            & (F.col("event_ts") < F.lit((hi + dt.timedelta(days=1)).isoformat()).cast("timestamp"))
        )
    flagged = N.flag_orders(orders, N.purchase_times(ev), spark.table(cfg.table("products")), cfg)
    if month:
        flagged = flagged.filter(_month_filter("order_ts", month))
    cond = _month_filter("order_ts", month)
    before = _rows_in(spark, cfg.table("order_lines"), cond)
    with ledger.step("order_lines", cfg.table("order_lines")) as r:
        fc_table = cfg.table("finance_corrections")
        fc = spark.table(fc_table) if spark.catalog.tableExists(fc_table) else None
        # written to a side branch, audited, and published only if the audit passes (gate.py)
        audited = gate.write_checked(spark, cfg, N.order_lines_out(flagged, cfg, fc), cond, before, **_write_options())
        r["rows"] = spark.table(cfg.table("order_lines")).count()
        r["message"] = (
            _before_after(spark, cfg.table("order_lines"), cond, before, month)
            or f"published after the gate: {audited.rows} lines in scope"
        )
    with ledger.step("order_lines_rejects", cfg.table("rejects")) as r:
        key = F.concat_ws("|", F.col("order_id"), F.col("line_no").cast("string"))
        rej = N.rejects_out(flagged, "order_lines", key, "order_ts", run_id)
        _replace_rejects(spark, cfg, rej, "order_lines", month)
        r["rows"] = spark.table(cfg.table("rejects")).filter(F.col("source") == "order_lines").count()


def step_corrections(spark, cfg, ledger, run_id, month):
    """Finance's list -> finance_corrections (de-duplicated), then one MERGE that
    sets the effective discount on the lines whose discount differs."""
    # Spark refuses to query only the corrupt-record column of a raw CSV, so the
    # (tiny) parsed file is cached first, as the error message itself advises
    raw = sources.read_corrections(spark, cfg).cache()
    raw.count()
    bad = raw.filter(F.col("_corrupt_record").isNotNull()).count()
    if bad:
        raise SystemExit(f"{bad} unparseable line(s) in the corrections file; nothing applied")
    key = ["order_id", "line_no"]
    cols = key + ["correct_discount_ghs", "reason", "raised_on"]
    # identical repeated rows collapse to one; the extra copies are listed
    first = raw.withColumn("_rn", F.row_number().over(Window.partitionBy(*cols).orderBy("_src_file")))
    deduped = first.filter(F.col("_rn") == 1).select(*cols)
    ol = spark.table(cfg.table("order_lines"))
    with ledger.step("finance_corrections", cfg.table("finance_corrections")) as r:
        out = deduped.join(ol.select(*key, F.lit(True).alias("_m")), key, "left").select(
            *cols, F.coalesce(F.col("_m"), F.lit(False)).alias("matched_line")
        )
        out.writeTo(cfg.table("finance_corrections")).tableProperty("format-version", "2").createOrReplace()
        r["rows"] = spark.table(cfg.table("finance_corrections")).count()
    with ledger.step("corrections_rejects", cfg.table("rejects")) as r:
        dup = first.filter(F.col("_rn") > 1).select(
            F.lit("finance_corrections").alias("source"),
            F.concat_ws("|", "order_id", F.col("line_no").cast("string")).alias("row_key"),
            F.lit(N.DUPLICATE_CORRECTION).alias("reason"),
            F.lit(None).cast("string").alias("scope_month"),
            F.col("_src_file").alias("src_file"),
            F.lit(run_id).alias("run_id"),
        )
        orphan = deduped.join(ol.select(*key), key, "left_anti").select(
            F.lit("finance_corrections").alias("source"),
            F.concat_ws("|", "order_id", F.col("line_no").cast("string")).alias("row_key"),
            F.lit(N.ORPHAN_CORRECTION).alias("reason"),
            F.lit(None).cast("string").alias("scope_month"),
            F.lit(cfg.corrections_path).alias("src_file"),
            F.lit(run_id).alias("run_id"),
        )
        _replace(dup.unionByName(orphan), cfg.table("rejects"), F.col("source") == "finance_corrections")
        r["rows"] = spark.table(cfg.table("rejects")).filter(F.col("source") == "finance_corrections").count()
    with ledger.step("apply_corrections", cfg.table("order_lines")) as r:
        # Only lines whose discount actually differs are offered to the MERGE, so a
        # repeat run offers nothing and rewrites no file. Written as SQL because
        # Spark 4.1 cannot plan a MERGE whose source DataFrame was built from the
        # target table through the DataFrame API.
        todo_sql = f"""
            SELECT c.order_id, c.line_no, c.correct_discount_ghs, c.reason
            FROM {cfg.table("finance_corrections")} c
            JOIN {cfg.table("order_lines")} t ON t.order_id = c.order_id AND t.line_no = c.line_no
            WHERE NOT (t.discount_ghs <=> c.correct_discount_ghs)
               OR NOT (t.correction_reason <=> c.reason)"""
        r["rows"] = spark.sql(f"SELECT count(*) FROM ({todo_sql})").first()[0]
        if r["rows"]:  # nothing to change -> no commit, no new snapshot
            before_id = tables.latest_snapshot_id(spark, cfg.table("order_lines"))
            spark.sql(f"""
                MERGE INTO {cfg.table("order_lines")} t USING ({todo_sql}) s
                ON t.order_id = s.order_id AND t.line_no = s.line_no
                WHEN MATCHED THEN UPDATE SET t.discount_ghs = s.correct_discount_ghs,
                                             t.correction_reason = s.reason""")
            # Tags keep these two snapshots out of reach of snapshot expiry, so the
            # before/after of Finance's corrections stays readable by time travel.
            # IF NOT EXISTS: the first application is the evidence; later runs keep it.
            after_id = tables.latest_snapshot_id(spark, cfg.table("order_lines"))
            for tag, snap in (("finance_corrections_before", before_id), ("finance_corrections_after", after_id)):
                spark.sql(f"ALTER TABLE {cfg.table('order_lines')} CREATE TAG IF NOT EXISTS {tag} AS OF VERSION {snap}")


def step_checks(spark, cfg, ledger, run_id, month):
    checks.run(spark, cfg, run_id, month)


_RUNNERS = {
    "dims": step_dims,
    "events": step_events,
    "order_lines": step_order_lines,
    "corrections": step_corrections,
    "checks": step_checks,
}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--month", default=None, help="reprocess one month, e.g. 2026-02")
    ap.add_argument("--steps", default=",".join(STEPS))
    ap.add_argument(
        "--exp",
        default=None,
        help="tuning experiments to switch on (see tuning.py); default: the adopted set; v1: none",
    )
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    tuning.activate(args.exp)
    spark = build_session(f"kk-build-{cfg.dataset}", tuning.spark_conf())
    spark.sparkContext.setLogLevel("ERROR")
    run_id = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    scope = args.month or "full"
    print(
        f"run {run_id} scope={scope} application_id={spark.sparkContext.applicationId} "
        f"experiments={tuning.describe()}\n{cfg.describe()}",
        flush=True,
    )
    tables.ensure_tables(spark, cfg)
    ledger = Ledger(spark, cfg, run_id, scope)
    t0 = time.time()
    for name in args.steps.split(","):
        _RUNNERS[name](spark, cfg, ledger, run_id, args.month)
    print(f"done in {time.time() - t0:,.1f}s", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
