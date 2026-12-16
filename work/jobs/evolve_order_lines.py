"""Mid-lab changes to the curated order_lines table, made on the existing table
without rebuilding history.

    spark-submit evolve_order_lines.py --dataset dev
    spark-submit evolve_order_lines.py --dataset dev --dry-run          # state and plan only
    spark-submit evolve_order_lines.py --dataset history --no-relayout  # skip step 5

Steps, each safe to repeat (a repeat finds nothing to do):
  1. state       rows, money totals, files per partition spec, the last-N-days query result
  2. tag         ``midlab_before`` on the current snapshot, so the old table stays readable
  3. partition   REPLACE PARTITION FIELD months(order_ts) WITH days(order_ts).
                 Metadata only: no data file is read or written, no snapshot is made.
                 Existing files keep their monthly spec; every later write uses days.
  4. column      ADD COLUMN correction_reason (metadata only), then one MERGE that sets
                 it from Finance's list on every line that has a correction row.
  5. relayout    rewrite the files of the last KK_HOT_WINDOW_DAYS days under the new
                 spec (a bounded rewrite, not a rebuild), so the window analysts read
                 by day is laid out by day. Optional; measured separately.
  6. verify      row counts and money totals unchanged; the window query returns the
                 same result before and after; invariants on correction_reason;
                 time travel to ``midlab_before`` (and ``midlab_after`` is tagged).

File-level proof (the lab asks for it): the set of data files that hold the table's
rows is recorded before step 3, after steps 3 and 4a (partition change and new column),
after the backfill and after the re-layout. Steps 3 and 4a must leave it identical and
make no snapshot; the backfill and the re-layout name exactly which files they
replaced. ``--prove-only`` prints the same comparison afterwards from the tags and the
snapshot history, so it can be shown on a table that was migrated earlier.

The "last N days" are counted back from --as-of, which defaults to the date of the
newest order line (the history ends on 30 Sep 2026, so "today" is not the anchor).
"""

from __future__ import annotations

import argparse
import datetime as dt
import time

import tables
from config import Settings
from ledger import Ledger
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from spark_session import build_session

DAY_FIELD, MONTH_FIELD = "days(order_ts)", "months(order_ts)"
BEFORE_TAG, AFTER_TAG = "midlab_before", "midlab_after"  # set from --tag-prefix in main()


def _spec_fields(spark: SparkSession, table: str) -> list[str]:
    """Current partition fields of the table, as DESCRIBE lists them."""
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    out, seen = [], False
    for r in rows:
        if r["col_name"] == "# Partitioning":
            seen = True
        elif seen and str(r["col_name"]).startswith("Part "):
            out.append(r["data_type"])
    return out


def _files_of(spark: SparkSession, table: str, snapshot: str | None = None) -> dict:
    """Data files that hold the table's rows (current, or at a tag/snapshot), with the
    number of rows each holds. Read from the table itself, so it is what a query sees."""
    src = f"{table} VERSION AS OF '{snapshot}'" if snapshot else table
    return {r["_file"]: r["n"] for r in spark.sql(f"SELECT _file, count(*) AS n FROM {src} GROUP BY _file").collect()}


def _diff(before: dict, after: dict) -> str:
    kept = set(before) & set(after)
    gone, new = set(before) - set(after), set(after) - set(before)
    return (
        f"{len(kept)} files untouched, {len(gone)} replaced "
        f"({sum(before[f] for f in gone):,} rows), {len(new)} written "
        f"({sum(after[f] for f in new):,} rows)"
    )


def _lineage(spark: SparkSession, table: str, tag: str) -> list:
    """Snapshots between the tagged one and the head of main, oldest first: (id, parent,
    operation). Found by walking parents back from the head, so snapshots left behind by
    a rollback (committed later but no longer in the table's history) are not counted."""
    tagged = _tag_snapshot(spark, table, tag)
    head = tables.latest_snapshot_id(spark, table)
    info = {
        r["snapshot_id"]: (r["parent_id"], r["operation"])
        for r in spark.sql(f"SELECT snapshot_id, parent_id, operation FROM {table}.snapshots").collect()
    }
    path, cur = [], head
    while cur is not None and cur != tagged:
        parent, op = info[cur]
        path.append((cur, parent, op))
        cur = parent
    return list(reversed(path)) if cur == tagged else []


def _prove_from_tags(spark: SparkSession, t: str) -> None:
    before_snap = _tag_snapshot(spark, t, BEFORE_TAG)
    after_snap = _tag_snapshot(spark, t, AFTER_TAG)
    print(f"   tags: {BEFORE_TAG} -> {before_snap}; {AFTER_TAG} -> {after_snap}", flush=True)
    lin = _lineage(spark, t, BEFORE_TAG)
    first = lin[0] if lin else None
    print(
        f"   snapshots after {BEFORE_TAG}: {len(lin)}; the first is {first[2] if first else None} "
        f"with parent {first[1] if first else None}",
        flush=True,
    )
    good = bool(first) and first[1] == before_snap and first[0] == after_snap
    print(
        f"   [{'ok' if good else 'FAIL'}] the first snapshot after the old state is the backfill "
        f"({AFTER_TAG}) and its parent is the old state: the partition change and the new column "
        f"made no snapshot of their own",
        flush=True,
    )
    fb, fa, fn = _files_of(spark, t, BEFORE_TAG), _files_of(spark, t, AFTER_TAG), _files_of(spark, t)
    print(f"   files in {BEFORE_TAG}: {len(fb)} holding {sum(fb.values()):,} rows", flush=True)
    print(f"   {BEFORE_TAG} -> {AFTER_TAG} (the backfill): {_diff(fb, fa)}", flush=True)
    print(f"   {AFTER_TAG} -> now (re-layout and any later runs): {_diff(fa, fn)}", flush=True)


def _tag_snapshot(spark: SparkSession, table: str, tag: str) -> int | None:
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = '{tag}' AND type = 'TAG'").first()
    return row[0] if row else None


def _files_by_spec(spark: SparkSession, table: str) -> dict:
    return {
        r["spec_id"]: (r["files"], r["rows"])
        for r in spark.sql(
            f"SELECT spec_id, count(*) AS files, sum(record_count) AS rows FROM {table}.files GROUP BY spec_id"
        ).collect()
    }


def _totals(spark: SparkSession, table: str, snapshot: str | None = None) -> tuple:
    src = f"{table} VERSION AS OF '{snapshot}'" if snapshot else table
    r = spark.sql(f"""SELECT count(*) AS n, sum(discount_ghs) AS disc, sum(discount_recorded_ghs) AS rec,
                      sum(quantity * unit_price_ghs - discount_ghs) AS net FROM {src}""").first()
    return (r["n"], r["disc"], r["rec"], r["net"])


def _window_query(spark: SparkSession, table: str, lo: dt.date, hi: dt.date, snapshot: str | None = None) -> tuple:
    """Net revenue by day and category over [lo, hi): the analysts' question.
    Returns (rows in the result, a checksum of it)."""
    src = f"{table} VERSION AS OF '{snapshot}'" if snapshot else table
    df = spark.sql(f"""SELECT CAST(order_ts AS DATE) AS d, category, count(*) AS lines,
                       sum(quantity * unit_price_ghs - discount_ghs) AS net
                       FROM {src} WHERE order_ts >= TIMESTAMP '{lo} 00:00:00'
                       AND order_ts < TIMESTAMP '{hi} 00:00:00' GROUP BY 1, 2""")
    agg = df.agg(F.count("*").alias("n"), F.sum("lines").alias("lines"), F.sum("net").alias("net")).first()
    return (agg["n"], agg["lines"], agg["net"])


def _candidate_files(spark: SparkSession, table: str, lo: dt.date) -> tuple:
    """Data files a query for dates >= lo must open, from file metadata alone: a
    day-partitioned file by its day, a month-partitioned one by its whole month.
    Returns (files, rows in those files, files in the table)."""
    lo_month = (lo.year - 1970) * 12 + (lo.month - 1)
    names = spark.table(f"{table}.files").schema["partition"].dataType.names
    parts = []
    if "order_ts_day" in names:
        parts.append(f"(partition.order_ts_day IS NOT NULL AND partition.order_ts_day >= DATE '{lo}')")
    if "order_ts_month" in names:
        parts.append(f"(partition.order_ts_month IS NOT NULL AND partition.order_ts_month >= {lo_month})")
    hit = " OR ".join(parts)
    r = spark.sql(f"""SELECT count(*) AS total,
        coalesce(sum(CASE WHEN {hit} THEN 1 ELSE 0 END), 0) AS files,
        coalesce(sum(CASE WHEN {hit} THEN record_count ELSE 0 END), 0) AS rows
        FROM {table}.files""").first()
    return (r["files"], r["rows"], r["total"])


def _monthly_files_in_window(spark: SparkSession, table: str, lo: dt.date) -> int:
    """Files still laid out by month that hold lines of the window (0 once re-laid-out)."""
    if "order_ts_month" not in spark.table(f"{table}.files").schema["partition"].dataType.names:
        return 0
    lo_month = (lo.year - 1970) * 12 + (lo.month - 1)
    return spark.sql(
        f"SELECT count(*) FROM {table}.files WHERE partition.order_ts_month IS NOT NULL "
        f"AND partition.order_ts_month >= {lo_month}"
    ).first()[0]


def _report_layout(spark, table, as_of: dt.date, label: str) -> None:
    print(
        f"   layout {label}: spec fields {_spec_fields(spark, table)}; files by spec {_files_by_spec(spark, table)}",
        flush=True,
    )
    for days in (7, 30, 90):
        lo = as_of - dt.timedelta(days=days)
        files, rows, total = _candidate_files(spark, table, lo)
        need = spark.sql(f"SELECT count(*) FROM {table} WHERE order_ts >= TIMESTAMP '{lo} 00:00:00'").first()[0]
        print(
            f"   last {days:>3} days: must open {files} of {total} files holding {rows:,} lines "
            f"to find {need:,} lines ({need / rows:.0%} of what is read)"
            if rows
            else f"   last {days} days: no files",
            flush=True,
        )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--as-of", default=None, help="anchor date for the last-N-days window (default: newest order line)")
    ap.add_argument("--dry-run", action="store_true", help="report the state and the plan; change nothing")
    ap.add_argument("--no-relayout", action="store_true", help="skip step 5 (the bounded rewrite of the hot window)")
    ap.add_argument("--tag-prefix", default="midlab", help="tags are <prefix>_before and <prefix>_after")
    ap.add_argument(
        "--prove-only",
        action="store_true",
        help="read-only: compare the files before and after from the tags and snapshot history",
    )
    args = ap.parse_args()
    global BEFORE_TAG, AFTER_TAG
    BEFORE_TAG, AFTER_TAG = f"{args.tag_prefix}_before", f"{args.tag_prefix}_after"
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session(f"kk-evolve-order-lines-{cfg.dataset}")
    spark.sparkContext.setLogLevel("ERROR")
    t = cfg.table("order_lines")
    fc = cfg.table("finance_corrections")
    ident = f"{cfg.namespace}.order_lines"
    run_id = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    print(f"run {run_id} application_id={spark.sparkContext.applicationId}\n{cfg.describe()}", flush=True)

    if args.prove_only:
        print("\n== file-level proof, from the tags and the snapshot history", flush=True)
        _prove_from_tags(spark, t)
        return 0

    newest = spark.sql(f"SELECT max(order_ts) FROM {t}").first()[0]
    as_of = dt.date.fromisoformat(args.as_of) if args.as_of else newest.date() + dt.timedelta(days=1)
    lo = as_of - dt.timedelta(days=cfg.hot_window_days)
    print(
        f"window: {lo} .. {as_of} (exclusive), {cfg.hot_window_days} days back from the day after the newest line",
        flush=True,
    )

    print("\n== 1. state before", flush=True)
    snaps_before = spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0]
    before = _totals(spark, t)
    q_before = _window_query(spark, t, lo, as_of)
    print(f"   rows={before[0]:,} discount={before[1]} recorded_discount={before[2]} net={before[3]}", flush=True)
    print(
        f"   window query (net by day and category): groups={q_before[0]} lines={q_before[1]} net={q_before[2]}",
        flush=True,
    )
    print(
        f"   snapshots={snaps_before} columns_have_reason={'correction_reason' in spark.table(t).columns}", flush=True
    )
    _report_layout(spark, t, as_of, "before")
    if args.dry_run:
        print("\ndry run: nothing changed", flush=True)
        return 0

    ledger = Ledger(spark, cfg, run_id, "midlab")

    print("\n== 2. tag the old state", flush=True)
    with ledger.step("midlab:tag_before", t) as r:
        snap = tables.latest_snapshot_id(spark, t)
        spark.sql(f"ALTER TABLE {t} CREATE TAG IF NOT EXISTS {BEFORE_TAG} AS OF VERSION {snap}")
        r["message"] = (
            f"tag {BEFORE_TAG} -> snapshot {_tag_snapshot(spark, t, BEFORE_TAG)} "
            f"(current snapshot {snap}; an existing tag is never moved)"
        )
        print(f"   {r['message']}", flush=True)

    files0, snap0 = _files_of(spark, t), tables.latest_snapshot_id(spark, t)

    print("\n== 3. partition by day (metadata only)", flush=True)
    with ledger.step("midlab:partition_by_day", t) as r:
        fields = _spec_fields(spark, t)
        t0 = time.perf_counter()
        if DAY_FIELD in fields:
            r["message"] = "already partitioned by day; nothing to do"
        else:
            if MONTH_FIELD in fields:
                spark.sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD {MONTH_FIELD} WITH {DAY_FIELD}")
            else:
                spark.sql(f"ALTER TABLE {t} ADD PARTITION FIELD {DAY_FIELD}")
            r["message"] = f"{time.perf_counter() - t0:.2f}s; spec now {_spec_fields(spark, t)}"
        print(f"   {r['message']}", flush=True)
    snaps_mid = spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0]
    print(
        f"   snapshots {snaps_before} -> {snaps_mid} (a metadata operation makes none); "
        f"files by spec {_files_by_spec(spark, t)}",
        flush=True,
    )

    print("\n== 4. add correction_reason and backfill it", flush=True)
    with ledger.step("midlab:add_column", t) as r:
        if "correction_reason" in spark.table(t).columns:
            r["message"] = "column exists already"
        else:
            t0 = time.perf_counter()
            spark.sql(
                f"ALTER TABLE {t} ADD COLUMN correction_reason STRING "
                f"COMMENT 'Finance reason, set on every line that has a correction row; NULL otherwise' "
                f"AFTER discount_ghs"
            )
            r["message"] = f"added in {time.perf_counter() - t0:.2f}s (metadata only)"
        print(f"   {r['message']}", flush=True)
    files1, snap1 = _files_of(spark, t), tables.latest_snapshot_id(spark, t)
    part_names = spark.table(f"{t}.files").schema["partition"].dataType.names
    with_day = (
        spark.sql(f"SELECT count(*) FROM {t}.files WHERE partition.order_ts_day IS NOT NULL").first()[0]
        if "order_ts_day" in part_names
        else 0
    )
    print(
        f"   file-level proof, steps 3 and 4a: snapshot {snap0} -> {snap1}; {_diff(files0, files1)}; "
        f"files with a day value in their partition data: {with_day} (older files show null for the "
        f"new field, as the lab says they should)",
        flush=True,
    )
    with ledger.step("midlab:backfill_reason", t) as r:
        todo = spark.sql(f"""SELECT count(*) FROM {fc} c JOIN {t} o
                             ON o.order_id = c.order_id AND o.line_no = c.line_no
                             WHERE NOT (o.correction_reason <=> c.reason)""").first()[0]
        r["rows"] = todo
        if todo:
            t0 = time.perf_counter()
            spark.sql(f"""MERGE INTO {t} t USING (SELECT order_id, line_no, reason FROM {fc}) s
                          ON t.order_id = s.order_id AND t.line_no = s.line_no
                          WHEN MATCHED AND NOT (t.correction_reason <=> s.reason)
                          THEN UPDATE SET t.correction_reason = s.reason""")
            r["message"] = f"{todo} line(s) set in {time.perf_counter() - t0:.1f}s"
        else:
            r["message"] = "every corrected line already has its reason"
        print(f"   {r['message']}", flush=True)
    snap_after = tables.latest_snapshot_id(spark, t)
    files2 = _files_of(spark, t)
    print(f"   file-level proof, backfill: {_diff(files1, files2)}", flush=True)
    spark.sql(f"ALTER TABLE {t} CREATE TAG IF NOT EXISTS {AFTER_TAG} AS OF VERSION {snap_after}")
    print(
        f"   tag {AFTER_TAG} -> snapshot {_tag_snapshot(spark, t, AFTER_TAG)} "
        f"(current snapshot {snap_after}; an existing tag is never moved)",
        flush=True,
    )

    if not args.no_relayout:
        print(f"\n== 5. re-lay-out the last {cfg.hot_window_days} days by day (bounded rewrite)", flush=True)
        with ledger.step("midlab:relayout_hot_window", t) as r:
            t0 = time.perf_counter()
            pending = _monthly_files_in_window(spark, t, lo)
            if pending:
                res = spark.sql(f"""CALL {cfg.catalog}.system.rewrite_data_files(
                    table => '{ident}',
                    where => "order_ts >= TIMESTAMP '{lo} 00:00:00'",
                    options => map('rewrite-all', 'true'))""").first()
                r["message"] = (
                    f"{pending} monthly file(s) in the window: "
                    f"rewritten_files={res['rewritten_data_files_count']} "
                    f"added_files={res['added_data_files_count']} in {time.perf_counter() - t0:.1f}s"
                )
            else:
                r["message"] = "no file of the window is still laid out by month; nothing to do"
            print(f"   {r['message']}", flush=True)

    files3 = _files_of(spark, t)
    print(f"   file-level proof, re-layout: {_diff(files2, files3)}", flush=True)

    print("\n== 6. verify", flush=True)
    _report_layout(spark, t, as_of, "after")
    after = _totals(spark, t)
    q_after = _window_query(spark, t, lo, as_of)
    print(f"   rows={after[0]:,} discount={after[1]} recorded_discount={after[2]} net={after[3]}", flush=True)
    ok = True

    def check(name: str, good: bool) -> None:
        nonlocal ok
        ok = ok and good
        print(f"   [{'ok' if good else 'FAIL'}] {name}", flush=True)

    check("steps 3 and 4a made no snapshot and replaced no file", snap0 == snap1 and files0 == files1)
    check("row count and money totals unchanged by the migration", before == after)
    check("the last-N-days query returns the same result", q_before == q_after)
    matched = spark.sql(
        f"SELECT count(*) FROM {fc} c JOIN {t} o ON o.order_id = c.order_id AND o.line_no = c.line_no"
    ).first()[0]
    with_reason = spark.sql(f"SELECT count(*) FROM {t} WHERE correction_reason IS NOT NULL").first()[0]
    check(f"lines with a reason ({with_reason}) = lines Finance corrected ({matched})", with_reason == matched)
    no_reason = spark.sql(
        f"SELECT count(*) FROM {t} WHERE discount_ghs <> discount_recorded_ghs AND correction_reason IS NULL"
    ).first()[0]
    check(f"lines whose discount changed but carry no reason: {no_reason}", no_reason == 0)
    print(
        "   reasons:",
        [
            (r[0], r[1])
            for r in spark.sql(
                f"SELECT correction_reason, count(*) FROM {t} WHERE correction_reason IS NOT NULL GROUP BY 1"
            ).collect()
        ],
        flush=True,
    )
    old_cols = spark.sql(f"SELECT * FROM {t} VERSION AS OF '{BEFORE_TAG}'").columns
    old = _totals(spark, t, BEFORE_TAG)
    print(
        f"   time travel to tag {BEFORE_TAG}: rows={old[0]:,}; has correction_reason column: "
        f"{'correction_reason' in old_cols}",
        flush=True,
    )
    check("the old table state is still readable and equal to what it was", old == before)
    print(f"\n{'OK' if ok else 'FAILED'}", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
