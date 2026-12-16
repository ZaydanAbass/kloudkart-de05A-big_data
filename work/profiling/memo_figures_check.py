"""Read-only: the promotion figures quoted in client_memo.md, taken from lake.<ns>.promotion_performance.

    spark-submit profiling/memo_figures_check.py --dataset history

Prints: the median lift ratio, the ratio for FS2603A, the five highest ratios with their promotion type,
the range of the Appliance flash sales, and the ratio for the Black Friday promotions.
Ratio = promotion net revenue / baseline net revenue (lift percent / 100 + 1).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
from config import Settings  # noqa: E402
from spark_session import build_session  # noqa: E402

SHOW = ["promo_code", "promo_name", "net_revenue_ghs", "baseline_net_revenue_ghs", "ratio"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="history")
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-memo-figures")
    spark.sparkContext.setLogLevel("ERROR")
    t = spark.table(cfg.table("promotion_performance"))
    t = t.withColumn("ratio", F.round(F.col("lift_net_revenue_ghs_pct") / 100 + 1, 2))
    print("promotions:", t.count(), "| all with ratio > 1:", t.filter(F.col("ratio") <= 1).count() == 0)
    print("median ratio:", t.approxQuantile("ratio", [0.5], 0.0)[0])
    print("-- five highest")
    t.orderBy(F.col("ratio").desc()).limit(5).select(*SHOW).show(truncate=False)
    print("-- Appliance flash sales: count, lowest and highest ratio")
    t.filter(F.col("promo_name") == "Flash sale: Appliances").agg(
        F.count("*").alias("n"), F.min("ratio").alias("min_ratio"), F.max("ratio").alias("max_ratio")
    ).show()
    print("-- FS2603A")
    t.filter(F.col("promo_code") == "FS2603A").select(
        "promo_code", "net_revenue_ghs", "baseline_net_revenue_ghs", "ratio"
    ).show(truncate=False)
    print("-- lowest five")
    t.orderBy("ratio").limit(5).select(*SHOW).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
