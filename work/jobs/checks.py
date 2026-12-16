"""Reconciliation and invariants for the curated tables.

Reconciliation answers: every raw row is either in a curated table or listed in
``rejects`` with a reason, and nothing is in neither. It is done two ways:

* counts:  raw rows = curated rows + rejected rows;
* a LEFT ANTI JOIN from the raw keys to the curated keys: the rows that fall
  out must be exactly the rejected rows, and none may be unexplained.

Invariants (unique keys, no nulls in required columns, discounts within the
line total, corrections applied, event lag within the configured limit) are
asserted here, not copied from a previous run. All problems are reported, then
the run fails with ``CheckFailed`` so a bad build never looks finished.
"""

from __future__ import annotations

import gate
import normalise as N
import sources
import tuning
from config import Settings
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


class CheckFailed(RuntimeError):
    pass


class _Report:
    def __init__(self, spark, cfg, run_id, scope):
        self.spark, self.cfg, self.run_id, self.scope = spark, cfg, run_id, scope
        self.rows: list[tuple] = []
        self.failures: list[str] = []

    def add(self, source, stage, rows, delta=None, reason=None):
        self.rows.append(
            (self.run_id, self.scope, source, stage, int(rows), None if delta is None else int(delta), reason)
        )

    def expect(self, ok: bool, message: str):
        if not ok:
            self.failures.append(message)

    def finish(self):
        from pyspark.sql.types import LongType, StringType, StructField, StructType

        schema = StructType(
            [
                StructField(n, t, True)
                for n, t in (
                    ("run_id", StringType()),
                    ("scope", StringType()),
                    ("source", StringType()),
                    ("stage", StringType()),
                    ("rows", LongType()),
                    ("delta", LongType()),
                    ("reason", StringType()),
                )
            ]
        )
        self.spark.createDataFrame(self.rows, schema).writeTo(self.cfg.table("reconciliation")).append()
        print("\n| Source | Stage | Rows | Delta | Reason |\n|---|---|---:|---:|---|")
        for _, _, src, stage, n, d, why in self.rows:
            print(f"| {src} | {stage} | {n:,} | {'' if d is None else f'{d:,}'} | {why or ''} |")
        if self.failures:
            print("\nCHECKS FAILED:")
            for f in self.failures:
                print(f"  - {f}")
            raise CheckFailed("; ".join(self.failures))
        print("\nall checks passed", flush=True)


def _by_reason(rej: DataFrame) -> dict[str, int]:
    return {r["reason"]: r["n"] for r in rej.groupBy("reason").agg(F.count("*").alias("n")).collect()}


def _scope(df: DataFrame, col: str, month: str | None) -> DataFrame:
    if not month:
        return df
    lo, hi = sources.month_bounds(month)
    return df.filter(
        (F.col(col) >= F.lit(lo.isoformat()).cast("timestamp")) & (F.col(col) < F.lit(hi.isoformat()).cast("timestamp"))
    )


def _rejects(spark, cfg, source: str, month: str | None) -> DataFrame:
    r = spark.table(cfg.table("rejects")).filter(F.col("source") == source)
    return r.filter(F.col("scope_month") == month) if month else r


def _events(spark, cfg, rep: _Report, month: str | None):
    legacy, platform = sources.read_clickstream(spark, cfg, check_footers=False, month=month)
    raw = None
    for d, conv in ((legacy, N.events_legacy), (platform, N.events_platform)):
        if d is not None:
            part = conv(d).select("event_id", "event_ts")
            raw = part if raw is None else raw.unionByName(part)
    raw = _scope(raw, "event_ts", month)
    cur = _scope(spark.table(cfg.table("events")), "event_ts", month)
    rej = _rejects(spark, cfg, "events", month)

    raw_n, cur_n = raw.count(), cur.count()
    by = _by_reason(rej)
    rej_n = sum(by.values())
    rep.add("events", "raw rows (both exporters)", raw_n)
    for reason, n in sorted(by.items()):
        rep.add("events", f"excluded: {reason}", n, -n, reason)
    rep.add("events", "curated rows", cur_n, cur_n - raw_n)
    rep.expect(raw_n == cur_n + rej_n, f"events: raw {raw_n} != curated {cur_n} + rejected {rej_n}")

    if tuning.enabled("fast-checks"):
        _events_fast(spark, cfg, rep, raw, cur, rej)
        return

    # left anti join: raw ids that are not in curated must be exactly the rejected non-duplicates
    dropped = raw.join(cur.select("event_id"), "event_id", "left_anti")
    not_dup = rej.filter(F.col("reason") != N.DUPLICATE_EVENT)
    unexplained = dropped.join(not_dup.select(F.col("row_key").alias("event_id")), "event_id", "left_anti").count()
    rep.add("events", "anti join: raw ids absent from curated and not rejected", unexplained, None, "must be 0")
    rep.expect(unexplained == 0, f"events: {unexplained} raw rows are neither curated nor rejected")

    dup_ids = cur.groupBy("event_id").count().filter(F.col("count") > 1).count()
    rep.expect(dup_ids == 0, f"events: {dup_ids} event_id values appear more than once")
    nulls = cur.filter(
        F.col("event_id").isNull()
        | F.col("event_ts").isNull()
        | F.col("event_type").isNull()
        | F.col("source_system").isNull()
    ).count()
    rep.expect(nulls == 0, f"events: {nulls} rows with a null required column")
    lag = (
        cur.filter(F.col("ingest_date").isNotNull())
        .agg(F.max(F.datediff("ingest_date", F.to_date("event_ts"))))
        .first()[0]
    )
    rep.add("events", "longest arrival lag seen (days)", lag or 0, None, f"limit {cfg.max_arrival_lag_days}")
    rep.expect(
        (lag or 0) <= cfg.max_arrival_lag_days,
        f"events: arrival lag {lag} days exceeds KK_MAX_ARRIVAL_LAG_DAYS={cfg.max_arrival_lag_days}; "
        "a month reprocess would miss late rows",
    )


_NUMERIC_ID = r"^(E|ev)(0|[1-9][0-9]{0,17})$"


def _odd_id(col):
    """True for an id that is not 'E' or 'ev' + digits with no leading zero (0 itself is allowed). The two
    exporters use different prefixes (legacy 'E600716', platform 'ev70590743'). Only ids
    of these shapes map one-to-one onto a number (digits * 2, plus 1 for 'ev'), so only
    then is the number a safe key."""
    return ~F.coalesce(F.col(col).rlike(_NUMERIC_ID), F.lit(False))


def _id_key(col: str, numeric: bool):
    if not numeric:
        return F.col(col)
    return F.regexp_extract(col, r"([0-9]+)$", 1).cast("bigint") * 2 + F.when(F.col(col).startswith("ev"), 1).otherwise(
        0
    )


def _events_fast(spark, cfg, rep: _Report, raw: DataFrame, cur: DataFrame, rej: DataFrame):
    """Same checks as above, cheaper: one pass over the curated events for nulls, id
    shape and lag; ids compared as numbers when every id has the expected shape (the
    text key otherwise); the per-id counts computed once and shared."""
    s = cur.agg(
        F.sum(
            F.when(
                F.col("event_id").isNull()
                | F.col("event_ts").isNull()
                | F.col("event_type").isNull()
                | F.col("source_system").isNull(),
                1,
            ).otherwise(0)
        ).alias("nulls"),
        F.sum(F.when(_odd_id("event_id"), 1).otherwise(0)).alias("odd_ids"),
        F.max(F.datediff("ingest_date", F.to_date("event_ts"))).alias("lag"),
    ).first()
    odd_raw = raw.filter(_odd_id("event_id")).count()
    numeric = (s["odd_ids"] or 0) == 0 and odd_raw == 0
    key = _id_key("event_id", numeric).alias("k")
    rep.add(
        "events",
        "info: id key used in the anti join",
        1 if numeric else 0,
        None,
        "1 = number (ids are E or ev + digits), 0 = text",
    )

    counts = cur.select(key).groupBy("k").count().persist(StorageLevel.DISK_ONLY)
    try:
        dup_ids = counts.filter(F.col("count") > 1).count()
        dropped = raw.select(key).join(counts.select("k"), "k", "left_anti")
        not_dup = (
            rej.filter(F.col("reason") != N.DUPLICATE_EVENT).select(F.col("row_key").alias("event_id")).select(key)
        )
        unexplained = dropped.join(not_dup, "k", "left_anti").count()
    finally:
        counts.unpersist()
    rep.add("events", "anti join: raw ids absent from curated and not rejected", unexplained, None, "must be 0")
    rep.expect(unexplained == 0, f"events: {unexplained} raw rows are neither curated nor rejected")
    rep.expect(dup_ids == 0, f"events: {dup_ids} event_id values appear more than once")
    rep.expect((s["nulls"] or 0) == 0, f"events: {s['nulls']} rows with a null required column")
    lag = s["lag"] or 0
    rep.add("events", "longest arrival lag seen (days)", lag, None, f"limit {cfg.max_arrival_lag_days}")
    rep.expect(
        lag <= cfg.max_arrival_lag_days,
        f"events: arrival lag {lag} days exceeds KK_MAX_ARRIVAL_LAG_DAYS={cfg.max_arrival_lag_days}; "
        "a month reprocess would miss late rows",
    )


def _order_lines(spark, cfg, rep: _Report, month: str | None):
    legacy, platform = sources.read_orders(spark, cfg, month=month)
    raw = None
    for d in (legacy, platform):
        if d is not None:
            part = d.select("order_id", "line_no")
            raw = part if raw is None else raw.unionByName(part)
    cur_all = spark.table(cfg.table("order_lines"))
    rej_all = spark.table(cfg.table("rejects")).filter(F.col("source") == "order_lines")
    key = ["order_id", "line_no"]
    rej_keys = (
        rej_all.withColumn("order_id", F.split("row_key", r"\|")[0])
        .withColumn("line_no", F.split("row_key", r"\|")[1].cast("int"))
        .select(*key)
    )

    # every raw key is curated or rejected (raw read is not limited to the month)
    gone = raw.join(cur_all.select(*key), key, "left_anti").join(rej_keys, key, "left_anti").count()
    rep.add("order_lines", "anti join: raw keys in neither curated nor rejects", gone, None, "must be 0")
    rep.expect(gone == 0, f"order_lines: {gone} raw lines are neither curated nor rejected")

    if not month:
        raw_n, cur_n = raw.count(), cur_all.count()
        by = _by_reason(rej_all)
        rep.add("order_lines", "raw rows (all exports)", raw_n)
        for reason, n in sorted(by.items()):
            rep.add("order_lines", f"excluded: {reason}", n, -n, reason)
        rep.add("order_lines", "curated rows", cur_n, cur_n - raw_n)
        rep.expect(
            raw_n == cur_n + sum(by.values()),
            f"order_lines: raw {raw_n} != curated {cur_n} + rejected {sum(by.values())}",
        )
        dropped = raw.join(cur_all.select(*key), key, "left_anti").count()
        not_super = rej_all.filter(F.col("reason") != N.SUPERSEDED_LINE).count()
        rep.expect(
            dropped == not_super,
            f"order_lines: {dropped} raw keys absent from curated but {not_super} rejected for other reasons",
        )

    # The value rules are defined once, in gate.py, where they run before the rows are published; here they
    # run again on what was published. A price above the catalogue list price means the money column changed
    # meaning (for example pesewas instead of cedis), which the file-footer check cannot see: names and types
    # are unchanged. Found by the drill 05A-2 rehearsal; on the real history the count is 0.
    cur = _scope(cur_all, "order_ts", month)
    counts = gate.order_line_rule_counts(spark, cfg, cur)
    rep.expect(
        counts.duplicate_keys == 0,
        f"order_lines: {counts.duplicate_keys} (order_id, line_no) keys appear more than once",
    )
    rep.expect(counts.broken_rows == 0, f"order_lines: {counts.broken_rows} rows break a required-column or value rule")
    rep.add("order_lines", "lines priced above the catalogue list price", counts.above_list_price, None, "must be 0")
    rep.expect(
        counts.above_list_price == 0,
        f"order_lines: {counts.above_list_price} lines are priced above the catalogue list price "
        "(a changed unit or currency?)",
    )

    # Finance's corrections: no matched line may still carry a different discount
    fc = spark.table(cfg.table("finance_corrections")).filter(F.col("matched_line"))
    stale = fc.join(cur_all, key).filter(F.col("discount_ghs") != F.col("correct_discount_ghs")).count()
    rep.add("order_lines", "lines whose discount differs from Finance's correction", stale, None, "must be 0")
    rep.expect(stale == 0, f"order_lines: {stale} corrected lines still carry the old discount")

    # every corrected line says why (Finance's reason), and only corrected lines do
    reasons = fc.select(*key, F.col("reason").alias("_fin_reason"))
    no_reason = (
        cur_all.filter(F.col("discount_ghs") != F.col("discount_recorded_ghs"))
        .filter(F.col("correction_reason").isNull())
        .count()
    )
    wrong_reason = (
        cur_all.join(reasons, key, "left").filter(~F.col("correction_reason").eqNullSafe(F.col("_fin_reason"))).count()
    )
    rep.add("order_lines", "corrected lines without a correction_reason", no_reason, None, "must be 0")
    rep.add(
        "order_lines", "lines whose correction_reason differs from Finance's reason", wrong_reason, None, "must be 0"
    )
    rep.expect(no_reason == 0, f"order_lines: {no_reason} corrected lines carry no correction_reason")
    rep.expect(wrong_reason == 0, f"order_lines: {wrong_reason} lines have a correction_reason that is not Finance's")

    shifted = (
        cur.filter(F.col("order_ts_shift_hours") > 0)
        .groupBy("channel")
        .agg(F.count("*").alias("n"), F.min("order_ts").alias("first"), F.max("order_ts").alias("last"))
        .collect()
    )
    for r in shifted:
        rep.add(
            "order_lines",
            f"info: hour offset removed, channel {r['channel']}",
            r["n"],
            None,
            f"{r['first']:%Y-%m-%d} .. {r['last']:%Y-%m-%d}",
        )


def run(spark: SparkSession, cfg: Settings, run_id: str, month: str | None) -> None:
    rep = _Report(spark, cfg, run_id, month or "full")
    _events(spark, cfg, rep, month)
    _order_lines(spark, cfg, rep, month)
    rep.finish()
