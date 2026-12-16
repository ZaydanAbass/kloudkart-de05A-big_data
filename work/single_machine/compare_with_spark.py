"""Check that the single-machine report gives the same answers as the Spark table.

    spark-submit compare_with_spark.py --dataset history --csv out_history.csv

A comparison of speed means nothing if the two do not compute the same thing, so
this runs first. Exact columns must match exactly (views, cart adds, purchases,
orders, units, net revenue, number of baseline windows); averages and lifts are
rounded in the Spark table, so they are compared to the rounding step.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
from config import Settings  # noqa: E402
from spark_session import build_session  # noqa: E402

EXACT = ["views", "cart_adds", "purchases", "orders", "units", "baseline_windows"]
MONEY = ["net_revenue_ghs"]
ROUNDED = [
    "baseline_views",
    "baseline_cart_adds",
    "baseline_purchases",
    "baseline_orders",
    "baseline_units",
    "baseline_net_revenue_ghs",
]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--csv", required=True, help="file name inside work/single_machine")
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-compare-single-machine")
    spark.sparkContext.setLogLevel("ERROR")
    sp = spark.table(cfg.table("promotion_performance")).toPandas().set_index("promo_code")
    spark.stop()
    du = pd.read_csv(Path(__file__).resolve().parent / args.csv).set_index("promo_code")
    sp, du = sp.sort_index(), du.sort_index()
    problems = []
    if list(sp.index) != list(du.index):
        problems.append("the two reports list different promotions")
    both = sp.index.intersection(du.index)
    for c in EXACT:
        bad = both[(sp.loc[both, c].astype(float) != du.loc[both, c].astype(float)).to_numpy()]
        problems += [f"{c}: {k} spark={sp.loc[k, c]} single={du.loc[k, c]}" for k in bad]
    for c in MONEY:
        bad = both[((sp.loc[both, c].astype(float) - du.loc[both, c].astype(float)).abs() > 0.005).to_numpy()]
        problems += [f"{c}: {k} spark={sp.loc[k, c]} single={du.loc[k, c]}" for k in bad]
    for c in ROUNDED:
        diff = (sp.loc[both, c].astype(float) - du.loc[both, c].astype(float)).abs()
        bad = both[(diff > 0.0051).to_numpy()]
        problems += [f"{c}: {k} spark={sp.loc[k, c]} single={du.loc[k, c]}" for k in bad]
    lift_cols = [c for c in du.columns if c.startswith("lift_")]
    for c in lift_cols:
        match = next((s for s in sp.columns if s.startswith(c.replace("_pct", "")) and s.endswith("_pct")), None)
        if match is None:
            problems.append(f"{c}: no matching column in the Spark table")
            continue
        both_v = pd.concat([sp.loc[both, match].astype(float), du.loc[both, c].astype(float)], axis=1).dropna()
        bad = both_v.index[((both_v.iloc[:, 0] - both_v.iloc[:, 1]).abs() > 0.051).to_numpy()]
        nulls_differ = both[(sp.loc[both, match].isna() != du.loc[both, c].isna()).to_numpy()]
        problems += [f"{c}: {k} spark={sp.loc[k, match]} single={du.loc[k, c]}" for k in list(bad) + list(nulls_differ)]
    print(f"compared {len(both)} promotions, {len(EXACT) + len(MONEY) + len(ROUNDED) + len(lift_cols)} columns each")
    if problems:
        print(f"DIFFERENT: {len(problems)} problem(s)")
        print("\n".join(problems[:30]))
        return 1
    print("SAME: every compared figure matches")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
