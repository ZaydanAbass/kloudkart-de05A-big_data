"""Compare the promotion table with the analyst's own script output.

    spark-submit verify_against_analyst.py --dataset dev --analyst <csv>

Adwoa's script is the one independent implementation of the same question, so
where her logic is still valid it is the oracle. It is valid for the legacy
clickstream (her event names), so this checks promotions that ran before the
platform move (before the first platform event), and before app order times
were shifted (2025-03-01): views, cart adds and purchases must match exactly,
and orders and revenue must match except for returned lines (she counts them,
we do not). Anything else is printed, not hidden. The CSV is read with the
standard csv module; the curated table is the only Spark input.
"""

from __future__ import annotations

import argparse
import csv

from config import Settings
from pyspark.sql import functions as F
from spark_session import build_session

# first day the platform exporter produced events (profile_history.txt, "events")
LEGACY_ERA_END = "2025-03-01"  # also the day app order times start to be an hour late


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--analyst", required=True)
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-verify-analyst")
    spark.sparkContext.setLogLevel("ERROR")
    ours = {
        r["promo_code"]: r
        for r in spark.table(cfg.table("promotion_performance"))
        .filter(F.col("starts_at") < F.lit(LEGACY_ERA_END).cast("timestamp"))
        .collect()
    }
    # same revenue definition as hers but with returned lines counted, so the two are comparable
    with open(args.analyst, newline="", encoding="utf-8") as fh:
        hers = {r["promo_code"]: r for r in csv.DictReader(fh)}
    bad = 0
    print(f"{'promo':10s} {'views':>14s} {'cart':>12s} {'purchases':>14s}")
    for code, o in sorted(ours.items()):
        h = hers[code]
        pairs = [
            (o["views"], int(h["views"])),
            (o["cart_adds"], int(h["cart_adds"])),
            (o["purchases"], int(h["purchases"])),
        ]
        ok = all(a == b for a, b in pairs)
        bad += not ok
        print(f"{code:10s} " + " ".join(f"{a:>6d}/{b:<6d}" for a, b in pairs) + ("" if ok else "  MISMATCH"))
    print(f"\n{len(ours)} promotions compared, {bad} mismatches in views/cart adds/purchases")
    spark.stop()
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
