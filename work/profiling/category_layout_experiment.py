"""Compare table layouts for the order lines, with category as a candidate partition field.

    spark-submit category_layout_experiment.py --dataset history [--steps build,run,drop] [--reps 5]

Hypotheses are in work/profiling/experiments_category_layout.md (written before the runs).

Reads the dataset's current order_lines table (read only) and copies it into four
scratch tables in a separate namespace, so no curated table, tag or snapshot is touched:

    days            days(order_ts)               the layout in place now
    days_category   days(order_ts), category     the candidate
    months          months(order_ts)             the layout before the mid-lab change
    days_sorted     days(order_ts), rows ordered by category inside each file

Then runs three queries on each copy, interleaved, with the result thrown away (noop sink):

    q1  last 90 days, net revenue and lines by day and category     (the brief's question)
    q2  the same, one category only
    q3  q1 over the last 7 days

Each query run sets a job description "<layout>|<query>|rep<n>", which
layout_scan_report.py uses to read bytes and rows scanned from the history server.
``--steps drop`` removes the scratch tables (only those four, only in the scratch namespace).
"""

from __future__ import annotations

import argparse
import datetime as dt
import statistics as st
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import tables  # noqa: E402
from config import Settings  # noqa: E402
from spark_session import build_session  # noqa: E402

# name -> (partition clause, rows ordered by category inside each file)
LAYOUTS = {
    "days": ("days(order_ts)", False),
    "days_category": ("days(order_ts), category", False),
    "months": ("months(order_ts)", False),
    "days_sorted": ("days(order_ts)", True),
    "category": ("category", False),  # added 16 Dec: category on its own, no time field
}
DEFAULT_LAYOUTS = "days,days_category,months,days_sorted"
QUERIES = {"q1": 90, "q2": 90, "q3": 7}  # query -> window in days
SCRATCH_SUFFIX = "layout_exp"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--steps", default="build,run")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--layouts", default=DEFAULT_LAYOUTS, help="comma list of layouts to build and run")
    ap.add_argument("--category", default=None, help="category for q2 (default: the one with most lines)")
    args = ap.parse_args()
    steps = set(args.steps.split(","))
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session(f"kk-category-layout-{cfg.dataset}")
    spark.sparkContext.setLogLevel("ERROR")
    src = cfg.table("order_lines")
    scratch = f"{cfg.catalog}.{cfg.namespace}_{SCRATCH_SUFFIX}"
    tbl = {name: f"{scratch}.{name}" for name in LAYOUTS}  # every layout, so --steps drop removes all
    chosen = args.layouts.split(",")
    unknown = [n for n in chosen if n not in LAYOUTS]
    if unknown:
        raise SystemExit(f"unknown layout(s): {unknown}")

    if "drop" in steps:
        for t in tbl.values():
            spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        spark.sql(f"DROP NAMESPACE IF EXISTS {scratch}")
        print(f"dropped the four scratch tables and namespace {scratch}")

    if "build" in steps:
        snap = spark.sql(f"SELECT snapshot_id FROM {src}.refs WHERE name = 'main'").first()[0]
        print(f"source={src} main snapshot={snap}")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {scratch}")
        want = spark.sql(
            f"SELECT count(*) n, sum(quantity * unit_price_ghs - discount_ghs) net FROM {src} VERSION AS OF {snap}"
        ).first()
        for name, (part, ordered) in ((n, LAYOUTS[n]) for n in chosen):
            t0 = time.perf_counter()
            spark.sql(f"DROP TABLE IF EXISTS {tbl[name]} PURGE")
            spark.sql(
                f"CREATE TABLE {tbl[name]} USING iceberg PARTITIONED BY ({part}) {tables._PROPS} "
                f"AS SELECT * FROM {src} VERSION AS OF {snap} LIMIT 0"
            )
            # Each write task sorts its rows by partition (and by category for days_sorted) and keeps one
            # file open at a time. The first attempt, with Iceberg's default write (one open file per
            # partition per task), ran out of the driver's 4 GB heap on days_category (2,912 partitions).
            order = f"{part}, category" if ordered else part
            spark.sql(f"ALTER TABLE {tbl[name]} WRITE DISTRIBUTED BY PARTITION LOCALLY ORDERED BY {order}")
            spark.sql(f"INSERT INTO {tbl[name]} SELECT * FROM {src} VERSION AS OF {snap}")
            got = spark.sql(
                f"SELECT count(*) n, sum(quantity * unit_price_ghs - discount_ghs) net FROM {tbl[name]}"
            ).first()
            ok = (got.n, got.net) == (want.n, want.net)
            print(f"built {name}: rows={got.n} net={got.net} same as source: {ok} ({time.perf_counter() - t0:.1f}s)")
            if not ok:
                raise SystemExit(f"{name} differs from the source; the experiment is invalid")

    if "filebytes" in steps:
        # Files a reader must open for each query, from the files metadata table: a file is a candidate when
        # its order_ts bounds overlap the window and (for q2) its category bounds include the category.
        # This is what Iceberg's planning can use (partition values and column bounds both appear in the bounds).
        as_of = spark.sql(f"SELECT max(order_ts) FROM {src}").first()[0].date() + dt.timedelta(days=1)
        cat = (
            args.category
            or spark.sql(
                f"SELECT category FROM {src} GROUP BY category ORDER BY count(*) DESC, category LIMIT 1"
            ).first()[0]
        )
        print(f"\n## Files a reader must open (as_of={as_of}, q2 category={cat})\n")
        print("| Query | Layout | Files | MB in those files | Rows in those files |\n|---|---|---:|---:|---:|")
        for q, days in QUERIES.items():
            lo = as_of - dt.timedelta(days=days)
            for name in chosen:
                cond = (
                    f"readable_metrics.order_ts.upper_bound >= TIMESTAMP '{lo} 00:00:00' "
                    f"AND readable_metrics.order_ts.lower_bound < TIMESTAMP '{as_of} 00:00:00'"
                    + (
                        f" AND readable_metrics.category.lower_bound <= '{cat}' "
                        f"AND readable_metrics.category.upper_bound >= '{cat}'"
                        if q == "q2"
                        else ""
                    )
                )
                f = spark.sql(
                    f"SELECT count(*) n, sum(file_size_in_bytes) b, sum(record_count) r "
                    f"FROM {tbl[name]}.files WHERE {cond}"
                ).first()
                print(f"| {q} | {name} | {f.n:,} | {f.b / 1048576:.2f} | {f.r:,} |")

    if not steps & {"run", "build"}:
        return

    print("\n## Files per layout (from the files metadata table)\n")
    print(
        "| Layout | Data files | Total MB | Average KB | Smallest KB | Largest KB | Rows |\n|---|---:|---:|---:|---:|---:|---:|"
    )
    for name in chosen:
        f = spark.sql(
            f"SELECT count(*) n, sum(file_size_in_bytes) b, avg(file_size_in_bytes) a, "
            f"min(file_size_in_bytes) lo, max(file_size_in_bytes) hi, sum(record_count) r FROM {tbl[name]}.files"
        ).first()
        print(
            f"| {name} | {f.n:,} | {f.b / 1048576:.1f} | {f.a / 1024:.0f} | {f.lo / 1024:.0f} | {f.hi / 1024:.0f} | {f.r:,} |"
        )

    if "run" not in steps:
        return
    as_of = spark.sql(f"SELECT max(order_ts) FROM {src}").first()[0].date() + dt.timedelta(days=1)
    cat = (
        args.category
        or spark.sql(f"SELECT category FROM {src} GROUP BY category ORDER BY count(*) DESC, category LIMIT 1").first()[
            0
        ]
    )
    print(f"\napplication_id={spark.sparkContext.applicationId} as_of={as_of} q2_category={cat} reps={args.reps}")

    def sql(layout: str, q: str) -> str:
        lo = as_of - dt.timedelta(days=QUERIES[q])
        where = f"order_ts >= TIMESTAMP '{lo} 00:00:00' AND order_ts < TIMESTAMP '{as_of} 00:00:00'" + (
            f" AND category = '{cat}'" if q == "q2" else ""
        )
        return (
            f"SELECT CAST(order_ts AS DATE) AS d, category, count(*) AS lines, "
            f"sum(quantity * unit_price_ghs - discount_ghs) AS net FROM {tbl[layout]} WHERE {where} GROUP BY 1, 2"
        )

    # the answer must be the same on every layout, or a speed comparison means nothing
    for q in QUERIES:
        answers = {layout: sorted(tuple(r) for r in spark.sql(sql(layout, q)).collect()) for layout in chosen}
        same = all(a == answers[chosen[0]] for a in answers.values())
        print(f"{q}: {len(answers[chosen[0]])} result rows; identical on all layouts: {same}")
        if not same:
            raise SystemExit(f"{q} gives different answers on different layouts; the experiment is invalid")

    res = {(layout, q): [] for layout in chosen for q in QUERIES}
    for rep in range(1, args.reps + 1):
        for q in QUERIES:
            for layout in chosen:
                spark.sparkContext.setJobDescription(f"{layout}|{q}|rep{rep}")
                df = spark.sql(sql(layout, q))
                t0 = time.perf_counter()
                df.write.format("noop").mode("overwrite").save()
                res[(layout, q)].append(time.perf_counter() - t0)
    spark.sparkContext.setJobDescription(None)

    print("\n## Wall seconds per query (cold = repetition 1; warm = the rest)\n")
    print("| Query | Layout | Cold s | Warm median s | Warm min s | Warm max s |\n|---|---|---:|---:|---:|---:|")
    for q in QUERIES:
        for layout in chosen:
            r = res[(layout, q)]
            w = r[1:]
            print(f"| {q} | {layout} | {r[0]:.2f} | {st.median(w):.2f} | {min(w):.2f} | {max(w):.2f} |")


if __name__ == "__main__":
    main()
