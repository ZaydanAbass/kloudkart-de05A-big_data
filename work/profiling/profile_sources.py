"""Profile the raw exports: one section per suspected problem, with counts.

    spark-submit work/profiling/profile_sources.py [--dataset dev] [--only events,dups]

Reads every source with explicit schemas (never inference), writes nothing
except a text report to work/profiling/results/profile_<dataset>.txt (profile_<dataset>_<sections>.txt with --only).
Raw exports are read-only evidence. Sections:

    events   vocabularies, time range, anonymous/null conventions, dark days
    dups     duplicate event ids and the re-sent file
    lag      arrival date versus event date (late arrival, partitioning)
    orders   exports, cross-export duplicates, pending status, volume
    shift    app-channel order time versus its purchase event
    lines    zero-price, bulk, discount, mis-recorded discount patterns
    refs     products and order/event references
    corr     Finance's corrections list
    promos   promotion calendar overlaps
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))

import sources  # noqa: E402
from config import Settings  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from spark_session import build_session  # noqa: E402

# Dates from the brief: the history covers 1 Oct 2024 to 30 Sep 2026.
HISTORY_START = "2024-10-01"
HISTORY_END_EXCLUSIVE = "2026-10-01"
# A purchase event precedes its order by seconds. Anything above this gap is
# treated as a shifted timestamp (the value is a detection threshold, not a fix).
SHIFT_DETECT_SECONDS = 1800

_out: list[str] = []


def say(text: str = "") -> None:
    print(text, flush=True)
    _out.append(text)


def emit(title: str, df: DataFrame, n: int = 40) -> None:
    rows = df.limit(n + 1).collect()
    say(f"\n-- {title}")
    say("   " + " | ".join(df.columns))
    for r in rows[:n]:
        say("   " + " | ".join("" if v is None else str(v) for v in r))
    if len(rows) > n:
        say(f"   ... (more than {n} rows)")


def timed(name, fn, spark):
    say(f"\n==================== {name}")
    t0 = time.time()
    fn(spark)
    say(f"   [{name}: {time.time() - t0:,.0f}s]")


def setup_views(spark, cfg):
    legacy, platform = sources.read_clickstream(spark, cfg, check_footers=False)
    legacy.createOrReplaceTempView("click_legacy")
    platform.createOrReplaceTempView("click_platform")
    spark.sql("""
      CREATE OR REPLACE TEMP VIEW ev AS
      SELECT event_id, event_type, event_ts, customer_id, product_id, order_id,
             _src_file AS src, 'legacy' AS grp FROM click_legacy
      UNION ALL
      SELECT event_id, event_type, event_ts, customer_id, product_id, order_id,
             _src_file AS src, 'platform' AS grp FROM click_platform""")
    o_leg, o_plat = sources.read_orders(spark, cfg)
    o_leg.createOrReplaceTempView("ord_legacy")
    o_plat.createOrReplaceTempView("ord_platform")
    spark.sql("""
      CREATE OR REPLACE TEMP VIEW o AS
      SELECT order_id, line_no, CAST(customer_id AS STRING) AS customer_id, product_id,
             quantity, unit_price_ghs, discount_ghs, promo_code, order_ts, channel,
             city, status, exported_at, _src_file AS src,
             to_date(regexp_extract(_src_file, 'export_date=([0-9-]+)', 1)) AS export_date,
             'legacy' AS grp FROM ord_legacy
      UNION ALL
      SELECT order_id, line_no, customer_id, product_id, quantity, unit_price_ghs,
             discount_ghs, promo_code, order_ts, channel, city, status, exported_at,
             _src_file, to_date(regexp_extract(_src_file, 'export_date=([0-9-]+)', 1)),
             'platform' FROM ord_platform""")
    # the latest export of each order line wins (used from here on for line analysis)
    (
        spark.sql("""
      SELECT * FROM (
        SELECT *, row_number() OVER (PARTITION BY order_id, line_no
                                     ORDER BY export_date DESC) AS rn FROM o) WHERE rn = 1""")
        .drop("rn")
        .createOrReplaceTempView("ol")
    )
    sources.read_products(spark, cfg).createOrReplaceTempView("products")
    sources.read_promotions(spark, cfg).createOrReplaceTempView("promotions")
    sources.read_corrections(spark, cfg).createOrReplaceTempView("corrections")


def s_events(spark):
    emit(
        "rows, time range and vocabulary per exporter",
        spark.sql("""
      SELECT grp, event_type, count(*) AS n, min(event_ts) AS first_ts, max(event_ts) AS last_ts
      FROM ev GROUP BY grp, event_type ORDER BY grp, event_type"""),
    )
    emit(
        "events outside the stated history window",
        spark.sql(f"""
      SELECT grp, sum(CASE WHEN event_ts < TIMESTAMP '{HISTORY_START}' THEN 1 ELSE 0 END) AS before_start,
             sum(CASE WHEN event_ts >= TIMESTAMP '{HISTORY_END_EXCLUSIVE}' THEN 1 ELSE 0 END) AS after_end
      FROM ev GROUP BY grp"""),
    )
    emit(
        "anonymous-customer convention per exporter (null for legacy, 0 for platform)",
        spark.sql("""
      SELECT grp, count(*) AS n,
             sum(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer,
             sum(CASE WHEN customer_id = 0 THEN 1 ELSE 0 END) AS zero_customer
      FROM ev GROUP BY grp"""),
    )
    emit(
        "product_id missing, by event type",
        spark.sql("""
      SELECT grp, event_type, count(*) AS n,
             sum(CASE WHEN product_id IS NULL THEN 1 ELSE 0 END) AS null_product,
             sum(CASE WHEN product_id = 0 THEN 1 ELSE 0 END) AS zero_product
      FROM ev GROUP BY grp, event_type ORDER BY grp, event_type"""),
    )
    emit(
        "purchase events: order_id present; order_id on non-purchase events",
        spark.sql("""
      SELECT grp,
        sum(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases,
        sum(CASE WHEN event_type = 'purchase' AND order_id IS NULL THEN 1 ELSE 0 END) AS purchase_no_order,
        sum(CASE WHEN event_type <> 'purchase' AND order_id IS NOT NULL THEN 1 ELSE 0 END) AS other_with_order
      FROM ev GROUP BY grp"""),
    )
    emit(
        "events per day around the platform cut-over",
        spark.sql("""
      SELECT to_date(event_ts) AS d, count(*) AS events FROM ev
      WHERE event_ts >= TIMESTAMP '2025-07-09' AND event_ts < TIMESTAMP '2025-07-18'
      GROUP BY 1 ORDER BY 1"""),
    )


def s_dups(spark):
    emit(
        "duplicate event ids (any exporter)",
        spark.sql("""
      SELECT count(*) AS ids_seen_more_than_once, sum(c - 1) AS surplus_rows,
             max(c) AS max_copies FROM (
        SELECT event_id, count(*) AS c FROM ev GROUP BY event_id HAVING count(*) > 1)"""),
    )
    emit(
        "re-sent files: do their rows exist elsewhere?",
        spark.sql("""
      WITH resent AS (SELECT event_id, src FROM ev WHERE src LIKE '%resend%'),
           others AS (SELECT event_id FROM ev WHERE src NOT LIKE '%resend%')
      SELECT (SELECT count(*) FROM resent) AS resent_rows,
             (SELECT count(*) FROM resent r LEFT SEMI JOIN others o ON r.event_id = o.event_id) AS also_in_originals,
             (SELECT count(DISTINCT src) FROM resent) AS resend_files,
             (SELECT min(src) FROM resent) AS example_file"""),
    )
    emit(
        "event-date range covered by re-sent rows",
        spark.sql("""
      SELECT to_date(event_ts) AS event_day, count(*) AS rows FROM ev
      WHERE src LIKE '%resend%' GROUP BY 1 ORDER BY 1"""),
    )


def s_lag(spark):
    emit(
        "platform: days between event and the folder it landed in",
        spark.sql("""
      SELECT least(datediff(to_date(regexp_extract(src, 'ingest_date=([0-9-]+)', 1)),
                            to_date(event_ts)), 5) AS lag_days_capped_at_5, count(*) AS n
      FROM ev WHERE grp = 'platform' GROUP BY 1 ORDER BY 1"""),
    )
    emit(
        "legacy: events filed under a different month than they happened in",
        spark.sql("""
      SELECT count(*) AS n,
        sum(CASE WHEN concat(regexp_extract(src, 'year=([0-9]+)', 1), '-',
                             regexp_extract(src, 'month=([0-9]+)', 1))
                  <> date_format(event_ts, 'yyyy-MM') THEN 1 ELSE 0 END) AS filed_under_other_month
      FROM ev WHERE grp = 'legacy'"""),
    )
    emit(
        "legacy folder year=2024/month=09 (before the history starts)",
        spark.sql("""
      SELECT count(*) AS events, min(event_ts) AS first_ts, max(event_ts) AS last_ts
      FROM ev WHERE src LIKE '%year=2024/month=09%'"""),
    )
    emit(
        "platform folders dated after the history window ends",
        spark.sql(f"""
      SELECT count(*) AS events FROM ev WHERE grp = 'platform'
        AND to_date(regexp_extract(src, 'ingest_date=([0-9-]+)', 1)) >= DATE '{HISTORY_END_EXCLUSIVE}'"""),
    )


def s_orders(spark):
    emit(
        "rows per export (and distinct order lines)",
        spark.sql("""
      SELECT export_date, grp, count(*) AS rows, count(DISTINCT order_id, line_no) AS lines,
             min(order_ts) AS first_order, max(order_ts) AS last_order
      FROM o GROUP BY export_date, grp ORDER BY export_date"""),
    )
    emit(
        "order lines present in more than one export",
        spark.sql("""
      SELECT exports, count(*) AS lines FROM (
        SELECT order_id, line_no, array_join(array_sort(collect_list(CAST(export_date AS STRING))), ' + ') AS exports
        FROM o GROUP BY order_id, line_no HAVING count(*) > 1) GROUP BY exports"""),
    )
    emit(
        "how the two copies of a re-exported line differ",
        spark.sql("""
      SELECT count(*) AS pairs,
        sum(CASE WHEN a.status <> b.status THEN 1 ELSE 0 END) AS status_differs,
        sum(CASE WHEN a.order_ts <> b.order_ts THEN 1 ELSE 0 END) AS order_ts_differs,
        sum(CASE WHEN a.discount_ghs <> b.discount_ghs THEN 1 ELSE 0 END) AS discount_differs,
        sum(CASE WHEN a.quantity <> b.quantity THEN 1 ELSE 0 END) AS quantity_differs
      FROM o a JOIN o b ON a.order_id = b.order_id AND a.line_no = b.line_no
                        AND a.export_date < b.export_date"""),
    )
    emit(
        "pending status by age of the order at export (latest export of each line)",
        spark.sql("""
      SELECT least(datediff(export_date, to_date(order_ts)), 12) AS age_days_capped_at_12,
             count(*) AS lines, sum(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending
      FROM ol GROUP BY 1 ORDER BY 1"""),
    )
    emit(
        "status mix (latest export of each line)",
        spark.sql("SELECT status, count(*) AS lines FROM ol GROUP BY status ORDER BY lines DESC"),
    )
    emit(
        "orders per day, last 7 days of the history",
        spark.sql("""
      SELECT to_date(order_ts) AS d, count(DISTINCT order_id) AS orders, count(*) AS lines
      FROM ol GROUP BY 1 ORDER BY 1 DESC"""),
        n=7,
    )
    emit(
        "average orders per day by quarter",
        spark.sql("""
      SELECT date_format(order_ts, 'yyyy-QQQ') AS quarter,
             round(count(DISTINCT order_id) / count(DISTINCT to_date(order_ts)), 0) AS orders_per_day
      FROM ol GROUP BY 1 ORDER BY 1"""),
    )


def s_shift(spark):
    spark.sql("""
      CREATE OR REPLACE TEMP VIEW gap AS
      SELECT ord.order_id, ord.channel, ord.ot, pe.pt,
             unix_timestamp(ord.ot) - unix_timestamp(pe.pt) AS gap_s
      FROM (SELECT order_id, min(order_ts) AS ot, first(channel) AS channel
            FROM ol GROUP BY order_id) ord
      JOIN (SELECT order_id, min(event_ts) AS pt FROM ev
            WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY order_id) pe
        ON ord.order_id = pe.order_id""")
    emit(
        "order time minus its purchase event, overall (seconds)",
        spark.sql("""
      SELECT count(*) AS orders_matched,
             percentile_approx(gap_s, 0.5) AS median_gap_s, min(gap_s) AS min_gap_s,
             max(gap_s) AS max_gap_s,
             sum(CASE WHEN gap_s > 1800 THEN 1 ELSE 0 END) AS gap_over_30_min FROM gap"""),
    )
    emit(
        "shifted orders by channel (gap over the detection threshold)",
        spark.sql(f"""
      SELECT channel, count(*) AS orders,
             sum(CASE WHEN gap_s > {SHIFT_DETECT_SECONDS} THEN 1 ELSE 0 END) AS shifted,
             min(CASE WHEN gap_s > {SHIFT_DETECT_SECONDS} THEN to_date(ot) END) AS first_shifted_day,
             max(CASE WHEN gap_s > {SHIFT_DETECT_SECONDS} THEN to_date(ot) END) AS last_shifted_day,
             percentile_approx(CASE WHEN gap_s > {SHIFT_DETECT_SECONDS} THEN gap_s END, 0.5) AS median_shift_s
      FROM gap GROUP BY channel ORDER BY channel"""),
    )
    emit(
        "app channel: orders and shifted orders by month",
        spark.sql(f"""
      SELECT date_format(ot, 'yyyy-MM') AS month, count(*) AS app_orders,
             sum(CASE WHEN gap_s > {SHIFT_DETECT_SECONDS} THEN 1 ELSE 0 END) AS shifted
      FROM gap WHERE channel = 'app' GROUP BY 1 ORDER BY 1"""),
        n=40,
    )
    emit(
        "orders with no purchase event, and purchase events with no order",
        spark.sql("""
      SELECT (SELECT count(DISTINCT order_id) FROM ol) AS orders,
             (SELECT count(*) FROM gap) AS orders_with_purchase_event,
             (SELECT count(DISTINCT order_id) FROM ev
              WHERE event_type = 'purchase' AND order_id IS NOT NULL) AS purchase_event_orders"""),
    )


def s_lines(spark):
    emit(
        "zero-price lines",
        spark.sql("""
      SELECT promo_code, count(*) AS lines, min(quantity) AS min_qty, max(quantity) AS max_qty
      FROM ol WHERE unit_price_ghs = 0 GROUP BY promo_code ORDER BY lines DESC"""),
        n=10,
    )
    emit(
        "bulk lines (quantity 20 or more) and who buys them",
        spark.sql("""
      SELECT customer_id, count(*) AS lines, sum(quantity) AS units,
             round(sum(quantity * unit_price_ghs), 0) AS gross_ghs
      FROM ol WHERE quantity >= 20 GROUP BY customer_id ORDER BY lines DESC"""),
        n=5,
    )
    emit(
        "share of all gross revenue from bulk lines",
        spark.sql("""
      SELECT round(100 * sum(CASE WHEN quantity >= 20 THEN quantity * unit_price_ghs END)
                   / sum(quantity * unit_price_ghs), 2) AS pct_gross_from_bulk_lines FROM ol"""),
    )
    emit(
        "impossible values",
        spark.sql("""
      SELECT sum(CASE WHEN quantity <= 0 THEN 1 ELSE 0 END) AS qty_nonpositive,
             sum(CASE WHEN unit_price_ghs < 0 THEN 1 ELSE 0 END) AS negative_price,
             sum(CASE WHEN discount_ghs < 0 THEN 1 ELSE 0 END) AS negative_discount,
             sum(CASE WHEN discount_ghs > quantity * unit_price_ghs THEN 1 ELSE 0 END) AS discount_over_line_total
      FROM ol"""),
    )
    emit(
        "promo code present but discount zero (price > 0), by promo and channel",
        spark.sql("""
      SELECT promo_code, channel, count(*) AS lines,
             sum(CASE WHEN discount_ghs = 0 THEN 1 ELSE 0 END) AS zero_discount
      FROM ol WHERE promo_code IS NOT NULL AND unit_price_ghs > 0 AND promo_code <> 'FREEGIFT'
      GROUP BY promo_code, channel HAVING sum(CASE WHEN discount_ghs = 0 THEN 1 ELSE 0 END) > 0
      ORDER BY zero_discount DESC"""),
        n=10,
    )
    emit(
        "share of lines with a promo code that carry no discount, by promo (top 8)",
        spark.sql("""
      SELECT promo_code, count(*) AS lines, round(100 * avg(CASE WHEN discount_ghs = 0 THEN 1 ELSE 0 END), 1) AS pct_zero_discount
      FROM ol WHERE promo_code IS NOT NULL AND unit_price_ghs > 0
      GROUP BY promo_code ORDER BY pct_zero_discount DESC"""),
        n=8,
    )
    emit(
        "best-seller concentration (events by product, top 3)",
        spark.sql("""
      SELECT product_id, count(*) AS events,
             round(100 * count(*) / sum(count(*)) OVER (), 2) AS pct_of_events
      FROM ev WHERE product_id IS NOT NULL GROUP BY product_id ORDER BY events DESC"""),
        n=3,
    )


def s_refs(spark):
    emit(
        "products: rows and duplicate ids",
        spark.sql("SELECT count(*) AS rows, count(DISTINCT product_id) AS ids FROM products"),
    )
    emit(
        "order lines whose product is not in the catalogue",
        spark.sql("""
      SELECT count(*) AS lines FROM ol LEFT ANTI JOIN products p ON ol.product_id = p.product_id"""),
    )
    emit(
        "events whose product is not in the catalogue (product present)",
        spark.sql("""
      SELECT count(*) AS events FROM ev LEFT ANTI JOIN products p ON ev.product_id = p.product_id
      WHERE ev.product_id IS NOT NULL AND ev.product_id <> 0"""),
    )
    emit(
        "cities and channels seen on order lines",
        spark.sql("""
      SELECT channel, count(*) AS lines FROM ol GROUP BY channel ORDER BY lines DESC"""),
    )
    emit("order-line cities", spark.sql("SELECT city, count(*) AS lines FROM ol GROUP BY city ORDER BY lines DESC"))


def s_corr(spark):
    emit(
        "corrections list: rows, distinct keys, unparseable lines",
        spark.sql("""
      SELECT count(*) AS rows, count(DISTINCT order_id, line_no) AS distinct_keys,
             sum(CASE WHEN _corrupt_record IS NOT NULL THEN 1 ELSE 0 END) AS corrupt_lines,
             min(raised_on) AS raised_on FROM corrections"""),
    )
    emit("corrections by reason", spark.sql("SELECT reason, count(*) AS rows FROM corrections GROUP BY reason"))
    emit(
        "exact duplicate rows in the list",
        spark.sql("""
      SELECT count(*) AS duplicated_keys, sum(c - 1) AS surplus_rows FROM (
        SELECT order_id, line_no, count(*) AS c FROM corrections GROUP BY order_id, line_no, correct_discount_ghs
        HAVING count(*) > 1)"""),
    )
    emit(
        "corrections whose order line does not exist, by reason",
        spark.sql("""
      SELECT c.reason, count(*) AS rows FROM corrections c
      LEFT ANTI JOIN ol ON c.order_id = ol.order_id AND c.line_no = ol.line_no GROUP BY c.reason"""),
    )
    emit(
        "corrections that match a line: recorded discount, and agreement with the promo rate",
        spark.sql("""
      SELECT c.reason, count(*) AS matched,
             sum(CASE WHEN ol.discount_ghs = 0 THEN 1 ELSE 0 END) AS recorded_discount_zero,
             sum(CASE WHEN c.correct_discount_ghs
                        = round(ol.unit_price_ghs * ol.quantity * p.discount_pct / 100, 2)
                      THEN 1 ELSE 0 END) AS equals_promo_rate_times_total,
             array_join(array_sort(collect_set(ol.promo_code)), ',') AS promos,
             array_join(array_sort(collect_set(ol.channel)), ',') AS channels
      FROM corrections c JOIN ol ON c.order_id = ol.order_id AND c.line_no = ol.line_no
      LEFT JOIN promotions p ON ol.promo_code = p.promo_code GROUP BY c.reason"""),
    )


def s_corr_mismatch(spark):
    emit(
        "corrections that do not equal promo rate x line total",
        spark.sql("""
      SELECT c.order_id, c.line_no, c.correct_discount_ghs AS finance_says,
             round(ol.unit_price_ghs * ol.quantity * p.discount_pct / 100, 2) AS rate_says,
             round(c.correct_discount_ghs - ol.unit_price_ghs * ol.quantity * p.discount_pct / 100, 4) AS diff,
             ol.quantity, ol.unit_price_ghs, p.discount_pct, ol.status
      FROM corrections c JOIN ol ON c.order_id = ol.order_id AND c.line_no = ol.line_no
      LEFT JOIN promotions p ON ol.promo_code = p.promo_code
      WHERE c.reason LIKE 'promo discount%'
        AND c.correct_discount_ghs <> round(ol.unit_price_ghs * ol.quantity * p.discount_pct / 100, 2)
      ORDER BY abs(c.correct_discount_ghs - ol.unit_price_ghs * ol.quantity * p.discount_pct / 100) DESC"""),
        20,
    )
    emit(
        "duplicate correction keys: do the copies agree?",
        spark.sql("""
      SELECT order_id, line_no, count(*) AS copies, count(DISTINCT correct_discount_ghs) AS distinct_values,
             count(DISTINCT reason) AS distinct_reasons
      FROM corrections GROUP BY order_id, line_no HAVING count(*) > 1"""),
    )
    emit("the 5 refund rows", spark.sql("SELECT * FROM corrections WHERE reason NOT LIKE 'promo discount%'"))


def s_corr_status(spark):
    emit(
        "status of lines Finance corrects (promo-discount reason only)",
        spark.sql("""
      SELECT ol.status, count(*) AS lines, round(sum(c.correct_discount_ghs), 2) AS correction_ghs
      FROM (SELECT DISTINCT order_id, line_no, correct_discount_ghs, reason FROM corrections
            WHERE reason LIKE 'promo discount%') c
      JOIN ol ON c.order_id = ol.order_id AND c.line_no = ol.line_no GROUP BY ol.status"""),
    )
    emit(
        "corrected lines: total and gross value of the affected promotion",
        spark.sql("""
      SELECT ol.promo_code, count(*) AS promo_lines,
             round(sum(ol.quantity * ol.unit_price_ghs), 2) AS gross_ghs,
             round(sum(ol.discount_ghs), 2) AS discount_recorded_ghs
      FROM ol WHERE ol.promo_code IN (SELECT DISTINCT ol2.promo_code FROM ol ol2 JOIN corrections c
                    ON c.order_id = ol2.order_id AND c.line_no = ol2.line_no)
      GROUP BY ol.promo_code"""),
    )


def s_promos(spark):
    emit(
        "promotions: count by kind",
        spark.sql("""
      SELECT CASE WHEN category = 'ALL' THEN 'day-long (all categories)' ELSE 'flash' END AS kind,
             count(*) AS promos FROM promotions GROUP BY 1"""),
    )
    emit(
        "promotions whose windows overlap another",
        spark.sql("""
      SELECT a.promo_code AS a, b.promo_code AS b, a.starts_at_local AS a_start,
             a.ends_at_local AS a_end, b.starts_at_local AS b_start, b.ends_at_local AS b_end
      FROM promotions a JOIN promotions b
        ON a.promo_code < b.promo_code
       AND to_timestamp(a.starts_at_local, 'yyyy-MM-dd HH:mm') < to_timestamp(b.ends_at_local, 'yyyy-MM-dd HH:mm')
       AND to_timestamp(b.starts_at_local, 'yyyy-MM-dd HH:mm') < to_timestamp(a.ends_at_local, 'yyyy-MM-dd HH:mm')"""),
    )
    emit(
        "promotions unparseable lines",
        spark.sql(
            "SELECT count(promo_code) AS rows_with_code, sum(CASE WHEN _corrupt_record IS NOT NULL THEN 1 ELSE 0 END) AS corrupt FROM promotions"
        ),
    )


SECTIONS = {
    "events": s_events,
    "dups": s_dups,
    "lag": s_lag,
    "orders": s_orders,
    "shift": s_shift,
    "lines": s_lines,
    "refs": s_refs,
    "corr": s_corr,
    "corrstatus": s_corr_status,
    "corrmismatch": s_corr_mismatch,
    "promos": s_promos,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--only", default=",".join(SECTIONS))
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("profile-sources")
    spark.sparkContext.setLogLevel("ERROR")
    say(f"Profile of {cfg.raw_dir}")
    setup_views(spark, cfg)
    for name in args.only.split(","):
        timed(name, SECTIONS[name], spark)
    suffix = "" if args.only == ",".join(SECTIONS) else "_" + "-".join(args.only.split(","))
    out = Path(__file__).resolve().parent / "results" / f"profile_{cfg.dataset}{suffix}.txt"
    out.write_text("\n".join(_out) + "\n", encoding="utf-8")
    say(f"\nwritten to {out.name}")
    spark.stop()


if __name__ == "__main__":
    main()
