"""Read-only: lines and net revenue (quantity x unit price - discount) by month, for the months given.

    spark-submit month_numbers.py --dataset drill --months 2026-07,2026-08,2026-09 [--branch audit]

Used by the gate test to show that a refused run left the numbers exactly as they were.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
from config import Settings  # noqa: E402
from spark_session import build_session  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--months", required=True)
    ap.add_argument("--branch", default=None, help="read this branch of the table instead of main")
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-month-numbers")
    spark.sparkContext.setLogLevel("ERROR")
    snap = spark.sql(f"SELECT snapshot_id FROM {cfg.table('order_lines')}.refs WHERE name = 'main'").first()[0]
    print(f"main snapshot {snap}")
    reader = spark.read.option("branch", args.branch) if args.branch else spark.read
    print(f"reading {'branch ' + args.branch if args.branch else 'main'}")
    rows = (
        reader.table(cfg.table("order_lines"))
        .withColumn("m", F.date_format("order_ts", "yyyy-MM"))
        .filter(F.col("m").isin(args.months.split(",")))
        .groupBy("m")
        .agg(
            F.count("*").alias("lines"),
            F.round(F.sum(F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")), 2).alias("net"),
        )
        .orderBy("m")
        .collect()
    )
    for r in rows:
        print(f"{r['m']}\t{r['lines']}\t{r['net']}")
    spark.stop()


if __name__ == "__main__":
    main()
