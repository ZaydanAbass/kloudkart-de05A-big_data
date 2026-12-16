"""The promotion-performance report from the raw exports, on ONE machine, no cluster.

    python promo_report_duckdb.py --dataset history --threads 2 --memory-limit 1500MB

This is the single-machine alternative that ADR 001 weighs against Spark. It
answers the same question as work/jobs/promo_performance.py and applies the same
cleaning rules as work/jobs/normalise.py, but reads the raw files straight into
DuckDB (one process, spills to local disk) and writes a CSV instead of Iceberg
tables. It is meant to run in the Pandas container (2 CPUs, 2 GB, no swap) and
again in the Spark container (4 CPUs, 6 GB) so both machines are tried.

What it does NOT do, so the timings are read fairly: it does not write the
curated Iceberg tables, the rejects table, the reconciliation checks or snapshot
history. The Spark runs it is compared with do all of that (see runtime_report.md).

Rules kept (each mirrors the Spark job, same Settings, same thresholds):
  * every source is read with named, cast columns; the file-footer guard of
    contracts.py runs first and stops the job when a column changed;
  * the earliest-arrived copy of a repeated event id wins (re-sent files lose);
  * the latest export of an order line wins; the whole-hour order-time offset is
    removed using the line's own purchase event;
  * Finance's de-duplicated corrections set the effective discount;
  * only delivered and pending lines count as revenue (pending shown separately).
"""

from __future__ import annotations

import argparse
import glob
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "jobs"))  # shared settings and schemas
sys.path.insert(0, str(HERE.parent / ".pylibs"))  # engine installed by install_duckdb.sh
# schemas.py declares column types with pyspark's type classes (no JVM is started
# here); the image ships the package under SPARK_HOME/python
_SPARK_PY = os.path.join(os.environ.get("SPARK_HOME", "/usr/local/spark"), "python")
sys.path.extend([_SPARK_PY] + glob.glob(os.path.join(_SPARK_PY, "lib", "py4j-*-src.zip")))

import contracts  # noqa: E402
import duckdb  # noqa: E402
import pandas as pd  # noqa: E402
import schemas  # noqa: E402
from config import Settings  # noqa: E402

EVENT_TYPES = ("view", "add_to_cart", "search", "wishlist", "purchase")
SHIFT_UNIT_SECONDS = 3600
METRICS = ["views", "cart_adds", "purchases", "orders", "units", "net_revenue_ghs"]


def q(items) -> str:
    return ", ".join("'" + str(i).replace("'", "''") + "'" for i in items)


def phase(label: str, t0: float, timings: dict) -> float:
    now = time.time()
    timings[label] = now - t0
    print(f"  {label:<34s}{now - t0:8.1f}s", flush=True)
    return now


# --------------------------------------------------------------- raw reads ----
def clickstream_sql(cfg: Settings, cols: str) -> str:
    """UNION of the two exporters, each with explicit, cast columns."""
    legacy = sorted(glob.glob(f"{cfg.clickstream_dir}/year=*/month=*/*.parquet"))
    platform = sorted(glob.glob(f"{cfg.clickstream_dir}/ingest_date=*/*.parquet"))
    contracts.classify(legacy, {"legacy": schemas.signature(schemas.LEGACY_CLICK)})
    contracts.classify(platform, {"platform": schemas.signature(schemas.PLATFORM_CLICK)})
    common = "event_id::VARCHAR AS event_id, product_id::INTEGER AS product_id, order_id::VARCHAR AS order_id"
    leg = (
        f"SELECT {common}, "
        "CASE event_type WHEN 'page_view' THEN 'view' WHEN 'cart_add' THEN 'add_to_cart' "
        "ELSE event_type END AS event_type, "
        "event_ts::TIMESTAMP AS event_ts, NULL::DATE AS ingest_date, "
        "filename AS src_file, file_row_number AS row_idx "
        f"FROM read_parquet({[*legacy]!r}, filename=true, file_row_number=true)"
    )
    plat = (
        f"SELECT {common}, event_type::VARCHAR AS event_type, "
        "event_ts::TIMESTAMP AS event_ts, "
        "regexp_extract(filename, 'ingest_date=(\\d{4}-\\d{2}-\\d{2})', 1)::DATE AS ingest_date, "
        "filename AS src_file, file_row_number AS row_idx "
        f"FROM read_parquet({[*platform]!r}, filename=true, file_row_number=true)"
    )
    return f"SELECT {cols} FROM ({leg} UNION ALL {plat})"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--threads", type=int, required=True)
    ap.add_argument("--memory-limit", required=True, help="engine memory cap, e.g. 1500MB")
    ap.add_argument(
        "--id-buckets",
        type=int,
        default=1,
        help="split the repeated-id search into this many hash parts (memory vs scans)",
    )
    ap.add_argument("--temp-dir", default="/tmp/duckdb_spill")
    ap.add_argument("--out", default=None, help="CSV with one row per promotion")
    args = ap.parse_args()

    cfg = Settings.from_env(dataset=args.dataset)
    start, end = cfg.history_start, cfg.history_end
    os.makedirs(args.temp_dir, exist_ok=True)
    con = duckdb.connect(":memory:")
    con.execute(f"SET threads={args.threads}")
    con.execute(f"SET memory_limit='{args.memory_limit}'")
    con.execute(f"SET temp_directory='{args.temp_dir}'")
    con.execute("SET preserve_insertion_order=false")  # lets big scans stream and spill
    con.execute("SET TimeZone='UTC'")
    print(
        f"dataset={cfg.dataset} threads={args.threads} memory_limit={args.memory_limit} id_buckets={args.id_buckets}",
        flush=True,
    )
    timings: dict[str, float] = {}
    t_all = t0 = time.time()

    # ---- reference data (small) -------------------------------------------------
    contracts.classify([cfg.products_path], {"products": schemas.signature(schemas.PRODUCTS)})
    con.execute(
        f"CREATE TABLE products AS SELECT product_id::INTEGER AS product_id, "
        f"category::VARCHAR AS category FROM read_parquet('{cfg.products_path}')"
    )
    con.execute(f"""CREATE TABLE promos AS SELECT
        promo_code, promo_name, category, discount_pct,
        strptime(starts_at_local, '%Y-%m-%d %H:%M') AS starts_at,
        strptime(ends_at_local, '%Y-%m-%d %H:%M') AS ends_at
        FROM read_csv('{cfg.promotions_path}', header=true, auto_detect=false, columns={{
          'promo_code':'VARCHAR','promo_name':'VARCHAR','category':'VARCHAR',
          'hero_product_id':'INTEGER','discount_pct':'INTEGER',
          'starts_at_local':'VARCHAR','ends_at_local':'VARCHAR'}})""")
    con.execute(f"""CREATE TABLE corrections AS SELECT DISTINCT order_id, line_no, correct_discount_ghs
        FROM read_csv('{cfg.corrections_path}', header=true, auto_detect=false, columns={{
          'order_id':'VARCHAR','line_no':'INTEGER','correct_discount_ghs':'DECIMAL(12,2)',
          'reason':'VARCHAR','raised_on':'DATE'}})""")
    t0 = phase("reference data", t0, timings)

    # ---- events pass 1: which copies of a repeated event id lose ---------------
    narrow = clickstream_sql(cfg, "event_id, ingest_date, src_file, row_idx")
    # One hash table over every event id does not fit in a small machine at large
    # volume. With --id-buckets N the ids are split by hash and each part is counted
    # on its own (N scans of the id column instead of one): slower, but the table
    # held in memory is N times smaller.
    con.execute("CREATE TABLE dup_ids (event_id VARCHAR)")
    for b in range(args.id_buckets):
        where = "" if args.id_buckets == 1 else f" AND hash(event_id) % {args.id_buckets} = {b}"
        con.execute(f"""INSERT INTO dup_ids SELECT event_id FROM ({narrow}) WHERE event_id IS NOT NULL{where}
            GROUP BY event_id HAVING count(*) > 1""")
    t0 = phase("events: find repeated ids", t0, timings)
    con.execute(f"""CREATE TABLE losers AS
        SELECT src_file, row_idx FROM (
          SELECT src_file, row_idx, row_number() OVER (
              PARTITION BY event_id ORDER BY ingest_date NULLS FIRST, src_file, row_idx) AS rn
          FROM ({narrow}) SEMI JOIN dup_ids USING (event_id))
        WHERE rn > 1""")
    n_losers = con.execute("SELECT count(*) FROM losers").fetchone()[0]
    t0 = phase("events: pick the copies to drop", t0, timings)

    # ---- events pass 2: hourly counts of the kept events -----------------------
    full = clickstream_sql(cfg, "event_id, product_id, order_id, event_type, event_ts, src_file, row_idx")
    con.execute(f"""CREATE TABLE kept AS
        SELECT date_trunc('hour', e.event_ts) AS hour, p.category, e.event_type, count(*) AS n
        FROM ({full}) e
        ANTI JOIN losers l ON l.src_file = e.src_file AND l.row_idx = e.row_idx
        LEFT JOIN products p ON p.product_id = e.product_id
        WHERE e.event_id IS NOT NULL AND e.event_type IN ({q(EVENT_TYPES)})
          AND e.event_ts >= TIMESTAMP '{start}' AND e.event_ts < TIMESTAMP '{end}'
        GROUP BY ALL""")
    t0 = phase("events: hourly counts", t0, timings)
    con.execute(f"""CREATE TABLE purchase_ts AS
        SELECT e.order_id, min(e.event_ts) AS purchase_ts
        FROM ({full}) e ANTI JOIN losers l ON l.src_file = e.src_file AND l.row_idx = e.row_idx
        WHERE e.event_id IS NOT NULL AND e.event_type = 'purchase'
          AND e.event_ts >= TIMESTAMP '{start}' AND e.event_ts < TIMESTAMP '{end}'
        GROUP BY e.order_id""")
    t0 = phase("events: first purchase per order", t0, timings)
    n_events = con.execute("SELECT sum(n) FROM kept").fetchone()[0]

    # ---- order lines -------------------------------------------------------------
    files = contracts.classify(
        sorted(glob.glob(f"{cfg.orders_dir}/export_date=*/*.parquet")),
        {"legacy": schemas.signature(schemas.ORDERS_LEGACY), "platform": schemas.signature(schemas.ORDERS_PLATFORM)},
    )
    cols = (
        "order_id::VARCHAR AS order_id, line_no::INTEGER AS line_no, product_id::INTEGER AS product_id, "
        "quantity::INTEGER AS quantity, unit_price_ghs::DECIMAL(12,2) AS unit_price_ghs, "
        "discount_ghs::DECIMAL(12,2) AS discount_recorded, order_ts::TIMESTAMP AS order_ts_recorded, "
        "status::VARCHAR AS status, exported_at::TIMESTAMP AS exported_at, filename AS src_file, "
        "regexp_extract(filename, 'export_date=(\\d{4}-\\d{2}-\\d{2})', 1)::DATE AS export_date"
    )
    parts = []
    if files.get("legacy"):
        parts.append(
            f"SELECT {cols}, CASE WHEN customer_id > 0 THEN 'C' || lpad(customer_id::VARCHAR, 7, '0') END "
            f"AS customer_id FROM read_parquet({files['legacy']!r}, filename=true)"
        )
    if files.get("platform"):
        parts.append(
            f"SELECT {cols}, customer_id::VARCHAR AS customer_id "
            f"FROM read_parquet({files['platform']!r}, filename=true)"
        )
    con.execute(f"""CREATE TABLE lines AS
        WITH raw AS ({" UNION ALL ".join(parts)}),
        latest AS (SELECT *, row_number() OVER (PARTITION BY order_id, line_no
                     ORDER BY exported_at DESC, export_date DESC, src_file DESC) AS rn FROM raw),
        shifted AS (
          SELECT l.*, pr.category, p.purchase_ts,
                 CASE WHEN p.purchase_ts IS NOT NULL THEN greatest(
                      floor((epoch(l.order_ts_recorded) - epoch(p.purchase_ts)) / {SHIFT_UNIT_SECONDS}), 0)
                      ELSE 0 END::INTEGER AS shift_h
          FROM latest l LEFT JOIN purchase_ts p USING (order_id)
          LEFT JOIN products pr ON pr.product_id = l.product_id WHERE l.rn = 1)
        SELECT s.order_id, s.category, s.quantity, s.status,
               s.order_ts_recorded - to_hours(s.shift_h) AS order_ts,
               s.quantity * s.unit_price_ghs AS gross,
               coalesce(c.correct_discount_ghs, s.discount_recorded) AS disc,
               s.quantity * s.unit_price_ghs - coalesce(c.correct_discount_ghs, s.discount_recorded) AS net,
               s.quantity >= {cfg.bulk_min_qty} AS is_bulk
        FROM shifted s LEFT JOIN corrections c ON c.order_id = s.order_id AND c.line_no = s.line_no
        WHERE s.category IS NOT NULL AND s.quantity > 0
          AND coalesce(regexp_matches(s.customer_id, '^C[0-9]{{7}}$'), false)
          AND s.order_ts_recorded - to_hours(s.shift_h) >= TIMESTAMP '{start}'
          AND s.order_ts_recorded - to_hours(s.shift_h) < TIMESTAMP '{end}'
          AND s.status IN ({q(cfg.revenue_statuses)})""")
    n_lines = con.execute("SELECT count(*) FROM lines").fetchone()[0]
    t0 = phase("order lines: clean and correct", t0, timings)

    # ---- promotion windows (a few hundred rows: plain Python) -----------------
    promos = con.execute("SELECT * FROM promos ORDER BY starts_at").df()
    daily = con.execute("SELECT date_trunc('day', hour)::DATE AS d, sum(n)::BIGINT AS n FROM kept GROUP BY 1").df()
    median = float(daily["n"].quantile(0.5, interpolation="lower"))
    dark = {pd.Timestamp(d).date() for d in daily.loc[daily["n"] < cfg.dark_day_fraction * median, "d"]}
    h0, h1 = pd.Timestamp(start), pd.Timestamp(end)

    def regime(day) -> str:
        if day.month == 12 and day.day <= 24:
            return "december_peak"
        if day.month == 1 and day.day <= 10:
            return "january_dip"
        return "ordinary"

    rows = []
    for p in promos.itertuples():
        p_all = p.category == "ALL"
        for off in range(-cfg.baseline_weeks, cfg.baseline_weeks + 1):
            ws, we = p.starts_at + pd.Timedelta(weeks=off), p.ends_at + pd.Timedelta(weeks=off)
            reason = None
            if off != 0:
                overlap = (
                    (promos["starts_at"] < we)
                    & (promos["ends_at"] > ws)
                    & ((promos["category"] == "ALL") | p_all | (promos["category"] == p.category))
                    & (promos["promo_code"] != p.promo_code)
                ).any()
                if ws < h0 or we > h1:
                    reason = "outside_history"
                elif overlap:
                    reason = "overlaps_promotion"
                elif ws.date() in dark or (we - pd.Timedelta(seconds=1)).date() in dark:
                    reason = "dark_day"
                elif regime(ws.date()) != regime(p.starts_at.date()):
                    reason = "different_seasonal_regime"
            rows.append((f"{p.promo_code}/{off}", p.promo_code, off, ws, we, p.category, p_all, reason))
    windows = pd.DataFrame(
        rows,
        columns=["w_id", "promo_code", "offset_weeks", "w_start", "w_end", "w_category", "w_all", "excluded_reason"],
    )
    for col in ("w_start", "w_end"):  # the metrics join on whole hours; refuse anything else
        if (windows[col].dt.minute != 0).any() or (windows[col].dt.second != 0).any():
            raise SystemExit(f"a window boundary is not a whole hour ({col}); hourly counts would be inexact")
    used = windows[windows["excluded_reason"].isna()].drop(columns="excluded_reason")
    con.register("used_w", used)
    con.execute("""CREATE TABLE hours AS
        SELECT w_id, w_start, w_end, w_category, w_all,
               unnest(generate_series(date_trunc('hour', w_start),
                                      date_trunc('hour', w_end - INTERVAL 1 SECOND), INTERVAL 1 HOUR)) AS hour
        FROM used_w""")
    t0 = phase("promotion windows", t0, timings)

    ev = con.execute("""SELECT h.w_id,
          sum(k.n) FILTER (WHERE k.event_type = 'view') AS views,
          sum(k.n) FILTER (WHERE k.event_type = 'add_to_cart') AS cart_adds,
          sum(k.n) FILTER (WHERE k.event_type = 'purchase') AS purchases
        FROM kept k JOIN hours h ON k.hour = h.hour AND (h.w_all OR k.category = h.w_category)
        GROUP BY h.w_id""").df()
    od = con.execute("""SELECT h.w_id, count(DISTINCT o.order_id) AS orders, sum(o.quantity) AS units,
          sum(o.gross) AS gross_ghs, sum(o.disc) AS discount_ghs, sum(o.net) AS net_revenue_ghs,
          sum(o.net) FILTER (WHERE o.status = 'pending') AS pending_ghs,
          sum(o.net) FILTER (WHERE o.is_bulk) AS bulk_net_ghs
        FROM lines o JOIN hours h ON date_trunc('hour', o.order_ts) = h.hour
             AND o.order_ts >= h.w_start AND o.order_ts < h.w_end
             AND (h.w_all OR o.category = h.w_category)
        GROUP BY h.w_id""").df()
    t0 = phase("window metrics", t0, timings)

    m = used[["w_id", "promo_code", "offset_weeks"]].merge(ev, on="w_id", how="left").merge(od, on="w_id", how="left")
    num = [c for c in m.columns if c not in ("w_id", "promo_code", "offset_weeks")]
    m[num] = m[num].astype(float).fillna(0)
    base = (
        m[m["offset_weeks"] != 0]
        .groupby("promo_code")
        .agg(baseline_windows=("w_id", "count"), **{f"baseline_{c}": (c, "mean") for c in METRICS})
    )
    pm = m[m["offset_weeks"] == 0].set_index("promo_code")
    out = (
        promos.set_index("promo_code")[["promo_name", "category", "discount_pct", "starts_at", "ends_at"]]
        .join(pm)
        .join(base)
    )
    out["baseline_windows"] = out["baseline_windows"].fillna(0).astype(int)
    for c in ("views", "purchases", "orders", "net_revenue_ghs"):
        b = out[f"baseline_{c}"]
        out[f"lift_{c.replace('_ghs', '')}_pct"] = ((out[c] / b - 1) * 100).where(b > 0)
    out = out.reset_index().sort_values("starts_at")
    t0 = phase("assemble report", t0, timings)

    total = time.time() - t_all
    print(
        f"report_rows={len(out)} events_kept={int(n_events):,} duplicate_copies_dropped={n_losers:,} "
        f"order_lines_kept={n_lines:,}",
        flush=True,
    )
    print(f"total_seconds={total:.1f}", flush=True)
    if args.out:
        out.to_csv(args.out, index=False)
        print(f"wrote {args.out}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
