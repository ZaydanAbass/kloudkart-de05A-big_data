"""Feasibility probe for the check-before-publish gate (scratch namespace only).

Questions, each answered by an assertion or a printed line:
  1. Can a filtered overwrite be written to an Iceberg branch while ``main`` stays untouched?
  2. Does a read of the branch see the new rows and a read of main the old ones?
  3. Does fast_forward publish the branch to main, and is that a metadata-only commit (no data file added)?
  4. Can a branch be created on a table that has no snapshot yet?

    spark-submit probe_iceberg_branch_write.py --dataset drill

It changes the table it is pointed at (it multiplies one month's prices by 100 on the branch, publishes,
then rolls main back to where it started), so point it only at a scratch dataset.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import tables  # noqa: E402
from config import Settings  # noqa: E402
from spark_session import build_session  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--month", default="2026-08")
    args = ap.parse_args()
    if args.dataset == "history":
        raise SystemExit("refusing to run the probe on the real history")
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-gate-probe")
    spark.sparkContext.setLogLevel("ERROR")
    t = cfg.table("order_lines")
    start = f"{args.month}-01"
    cond = (F.col("order_ts") >= F.lit(start).cast("timestamp")) & (
        F.col("order_ts") < F.add_months(F.lit(start).cast("date"), 1).cast("timestamp")
    )

    def total(df):
        return df.filter(cond).agg(F.count("*"), F.sum("unit_price_ghs")).first()

    s0 = tables.latest_snapshot_id(spark, t)
    main_before = total(spark.table(t))
    print(f"main before: snapshot {s0} rows,price_sum = {tuple(main_before)}")

    rollback_sql = f"CALL {cfg.catalog}.system.rollback_to_snapshot('{cfg.namespace}.order_lines', {s0})"
    staged = (
        spark.table(t).filter(cond).withColumn("unit_price_ghs", (F.col("unit_price_ghs") * 100).cast("decimal(12,2)"))
    )
    methods = {
        "A writeTo(table).option('branch','audit')": lambda: (
            staged.writeTo(t).option("branch", "audit").overwrite(cond)
        ),
        "B writeTo('<table>.branch_audit')": lambda: staged.writeTo(f"{t}.branch_audit").overwrite(cond),
        "C session conf spark.wap.branch=audit": lambda: (
            spark.conf.set("spark.wap.branch", "audit"),
            staged.writeTo(t).overwrite(cond),
        ),
    }
    working = None
    for name, write in methods.items():
        spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH audit")
        spark.conf.unset("spark.wap.branch")
        try:
            write()
        except Exception as exc:  # noqa: BLE001
            print(f"   {name}: write failed ({type(exc).__name__}: {str(exc)[:120]})")
            spark.conf.unset("spark.wap.branch")
            continue
        spark.conf.unset("spark.wap.branch")
        main_moved = tables.latest_snapshot_id(spark, t) != s0
        branch_view = total(spark.read.option("branch", "audit").table(t))
        print(
            f"   {name}: main moved = {main_moved}; branch sees {tuple(branch_view)}; main sees {tuple(total(spark.table(t)))}"
        )
        if main_moved:
            spark.sql(rollback_sql)
        elif working is None and branch_view[1] != main_before[1]:
            working = name
            break
    print(f"1/2. the method that left main untouched and put the rows on the branch: {working}")
    assert working is not None
    assert tables.latest_snapshot_id(spark, t) == s0 and tuple(total(spark.table(t))) == tuple(main_before)

    snaps_before = spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0]
    branch_head = spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'audit'").first()[0]
    spark.sql(f"CALL {cfg.catalog}.system.fast_forward('{cfg.namespace}.order_lines', 'main', 'audit')")
    s1 = tables.latest_snapshot_id(spark, t)
    snaps_after = spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0]
    print(
        f"3. after fast_forward: main head {s1} = the branch's head {branch_head}: {s1 == branch_head}; "
        f"snapshots before/after = {snaps_before}/{snaps_after} (a pointer moved, no new commit); "
        f"main sees {tuple(total(spark.table(t)))}"
    )
    assert s1 == branch_head and snaps_after == snaps_before
    spark.sql(f"ALTER TABLE {t} DROP BRANCH audit")

    spark.sql(f"CALL {cfg.catalog}.system.rollback_to_snapshot('{cfg.namespace}.order_lines', {s0})")
    restored = tuple(total(spark.table(t)))
    print(f"   rolled main back to {s0}: {restored} (equal to the start: {restored == tuple(main_before)})")
    assert restored == tuple(main_before)

    probe = f"{cfg.catalog}.{cfg.namespace}.probe_empty"
    spark.sql(f"DROP TABLE IF EXISTS {probe}")
    spark.sql(f"CREATE TABLE {probe} (a INT) USING iceberg TBLPROPERTIES ('format-version'='2')")
    try:
        spark.sql(f"ALTER TABLE {probe} CREATE OR REPLACE BRANCH audit")
        print("4. a branch can be created on a table with no snapshot: yes")
    except Exception as exc:  # noqa: BLE001 - the probe reports whatever Iceberg says
        print(f"4. a branch can be created on a table with no snapshot: NO ({type(exc).__name__}: {str(exc)[:160]})")
    spark.sql(f"DROP TABLE IF EXISTS {probe}")
    spark.stop()


if __name__ == "__main__":
    main()
