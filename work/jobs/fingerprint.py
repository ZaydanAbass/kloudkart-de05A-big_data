"""Row count and a content hash per month for the curated fact tables.

    spark-submit fingerprint.py --dataset dev [--month 2026-03]

Run before and after a reprocess: identical output means the run changed nothing
(order of rows does not matter: the hash is a sum). Built-in xxhash64 over every
column, so a changed value in any column changes the hash.
"""

from __future__ import annotations

import argparse

from config import Settings
from pyspark.sql import functions as F
from spark_session import build_session

_TS_COL = {"events": "event_ts", "order_lines": "order_ts"}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--month", default=None)
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-fingerprint")
    spark.sparkContext.setLogLevel("ERROR")
    for name, ts in _TS_COL.items():
        df = spark.table(cfg.table(name))
        df = df.withColumn("_m", F.date_format(ts, "yyyy-MM"))
        if args.month:
            df = df.filter(F.col("_m") == args.month)
        rows = (
            df.groupBy("_m")
            .agg(
                F.count("*").alias("rows"),
                F.sum(F.xxhash64(*[c for c in df.columns if c != "_m"]).cast("decimal(38,0)")).alias("hash"),
            )
            .orderBy("_m")
            .collect()
        )
        for r in rows:
            print(f"FP {name:12s} {r['_m']} rows={r['rows']:>9,} hash={r['hash']}")
    spark.stop()


if __name__ == "__main__":
    main()
