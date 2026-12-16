"""Time the analysts' query (net revenue by day and category, last N days) on the
monthly layout (the tag ``midlab_before``) and on the daily layout (the current table).

    spark-submit window_query_timing.py --dataset history [--reps 5]

Each repetition runs every (layout, window) pair once, interleaved, so a slow moment
hits both layouts alike. The result is written with the noop sink so all the work is
done and nothing is saved. Repetition 1 is reported on its own as the cold run.
Files opened are read from the Spark UI's scan metrics, not guessed.
"""

import argparse
import datetime as dt
import statistics as st
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
from config import Settings  # noqa: E402
from spark_session import build_session  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", default=None)
ap.add_argument("--reps", type=int, default=5)
ap.add_argument("--tag", default="midlab_before")
ap.add_argument("--windows", default="7,30,90")
args = ap.parse_args()
cfg = Settings.from_env(dataset=args.dataset)
spark = build_session(f"kk-window-timing-{cfg.dataset}")
spark.sparkContext.setLogLevel("ERROR")
t = cfg.table("order_lines")
as_of = spark.sql(f"SELECT max(order_ts) FROM {t}").first()[0].date() + dt.timedelta(days=1)
windows = [int(w) for w in args.windows.split(",")]
layouts = {"monthly (tag)": f"{t} VERSION AS OF '{args.tag}'", "daily (now)": t}


def run(src: str, days: int) -> float:
    lo = as_of - dt.timedelta(days=days)
    df = spark.sql(f"""SELECT CAST(order_ts AS DATE) AS d, category, count(*) AS lines,
                       sum(quantity * unit_price_ghs - discount_ghs) AS net
                       FROM {src} WHERE order_ts >= TIMESTAMP '{lo} 00:00:00'
                       AND order_ts < TIMESTAMP '{as_of} 00:00:00' GROUP BY 1, 2""")
    t0 = time.perf_counter()
    df.write.format("noop").mode("overwrite").save()
    return time.perf_counter() - t0


print(f"application_id={spark.sparkContext.applicationId} dataset={cfg.dataset} as_of={as_of} reps={args.reps}")
res = {(layout, w): [] for layout in layouts for w in windows}
for rep in range(args.reps):
    for w in windows:
        for name, src in layouts.items():
            res[(name, w)].append(run(src, w))
print("\n| Window | Layout | Cold (run 1) s | Warm median s | Warm min s | Warm max s |\n|---|---|---:|---:|---:|---:|")
for w in windows:
    for name in layouts:
        r = res[(name, w)]
        warm = r[1:]
        print(f"| last {w} days | {name} | {r[0]:.2f} | {st.median(warm):.2f} | {min(warm):.2f} | {max(warm):.2f} |")
