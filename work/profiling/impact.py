"""What each data fault does to a number the client reads (read-only).

    spark-submit impact.py --dataset history

Runs on the curated tables and, where the curated table has already removed the
fault, on the one raw file that shows it. Nothing is written. The report becomes
the "Effect on the client's number" lines of data_findings.md, so every figure
there can be reproduced with this one command.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))
import pandas as pd  # noqa: E402
import schemas  # noqa: E402
from config import Settings  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from spark_session import build_session  # noqa: E402

pd.set_option("display.width", 220)
pd.set_option("display.max_columns", 30)
pd.set_option("display.max_rows", 200)


def show(spark, title: str, sql: str, rows: int = 60) -> None:
    print(f"\n-- {title}", flush=True)
    df = spark.sql(sql).limit(rows).toPandas()
    print(df.to_string(index=False) if len(df) else "   (no rows)", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default=None)
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-impact")
    spark.sparkContext.setLogLevel("ERROR")
    t = cfg.table
    rev = ",".join(f"'{s}'" for s in cfg.revenue_statuses)
    print(f"Impact of each fault on the client's numbers ({cfg.dataset})")

    show(
        spark,
        "reconciliation table as written by the last checks run",
        f"SELECT * FROM {t('reconciliation')} ORDER BY 1, 2",
        80,
    )

    # ---- F: one-hour order-time offset on the app channel ----------------------
    win = f"""
      SELECT p.promo_code, p.starts_at, p.ends_at,
             count(DISTINCT CASE WHEN ol.order_ts >= p.starts_at AND ol.order_ts < p.ends_at
                                 THEN ol.order_id END) AS orders_corrected,
             count(DISTINCT CASE WHEN ol.order_ts_recorded >= p.starts_at AND ol.order_ts_recorded < p.ends_at
                                 THEN ol.order_id END) AS orders_as_recorded,
             sum(CASE WHEN ol.order_ts >= p.starts_at AND ol.order_ts < p.ends_at
                      THEN ol.quantity*ol.unit_price_ghs - ol.discount_ghs END) AS net_corrected,
             sum(CASE WHEN ol.order_ts_recorded >= p.starts_at AND ol.order_ts_recorded < p.ends_at
                      THEN ol.quantity*ol.unit_price_ghs - ol.discount_ghs END) AS net_as_recorded
      FROM {t("promotions")} p JOIN {t("order_lines")} ol
        ON ol.order_ts_recorded >= p.starts_at - INTERVAL 2 HOUR AND ol.order_ts_recorded < p.ends_at + INTERVAL 2 HOUR
       AND (p.is_all_categories OR ol.category = p.category) AND ol.status IN ({rev})
      GROUP BY p.promo_code, p.starts_at, p.ends_at"""
    spark.sql(win).createOrReplaceTempView("shift_effect")
    show(
        spark,
        "F  one-hour offset: promotions in the affected period, orders in the window as recorded vs corrected",
        """SELECT count(*) AS promos_in_period,
                   sum(CASE WHEN orders_as_recorded <> orders_corrected THEN 1 ELSE 0 END) AS promos_changed,
                   round(avg(abs(orders_as_recorded/orders_corrected - 1))*100, 1) AS mean_abs_error_pct,
                   round(percentile_approx(abs(orders_as_recorded/orders_corrected - 1), 0.5)*100, 1) AS median_abs_error_pct,
                   round(max(abs(orders_as_recorded/orders_corrected - 1))*100, 1) AS max_abs_error_pct,
                   round(avg(abs(net_as_recorded/net_corrected - 1))*100, 1) AS mean_abs_net_error_pct,
                   round(max(abs(net_as_recorded/net_corrected - 1))*100, 1) AS max_abs_net_error_pct
            FROM shift_effect WHERE starts_at >= '2025-03-01' AND ends_at < '2026-05-01' AND orders_corrected > 0""",
    )
    show(
        spark,
        "F  five largest errors",
        """SELECT promo_code, starts_at, orders_as_recorded, orders_corrected,
                   round((orders_as_recorded/orders_corrected - 1)*100, 1) AS orders_error_pct,
                   round(net_as_recorded) AS net_as_recorded, round(net_corrected) AS net_corrected
            FROM shift_effect WHERE starts_at >= '2025-03-01' AND ends_at < '2026-05-01' AND orders_corrected > 0
            ORDER BY abs(orders_as_recorded/orders_corrected - 1) DESC""",
        5,
    )
    show(
        spark,
        "F  lines whose calendar day changes when the hour is removed",
        f"""SELECT count(*) AS shifted_lines,
                   sum(CASE WHEN to_date(order_ts) <> to_date(order_ts_recorded) THEN 1 ELSE 0 END) AS lines_on_another_day
            FROM {t("order_lines")} WHERE order_ts_shift_hours > 0""",
    )

    show(
        spark,
        "F  the promotion with the largest net revenue error (all promotions in the period)",
        """SELECT promo_code, round(net_as_recorded) AS net_as_recorded, round(net_corrected) AS net_corrected,
                   round((net_as_recorded/net_corrected - 1)*100, 1) AS net_error_pct
            FROM shift_effect WHERE starts_at >= '2025-03-01' AND ends_at < '2026-05-01' AND net_corrected > 0
            ORDER BY abs(net_as_recorded/net_corrected - 1) DESC""",
        3,
    )

    # ---- B: the two exporters name event types differently ---------------------
    show(
        spark,
        "B  views and cart adds by exporter (a script that knows only page_view/cart_add sees the legacy rows)",
        f"""SELECT source_system, event_type, count(*) AS events FROM {t("events")}
             WHERE event_type IN ('view','add_to_cart') GROUP BY 1,2 ORDER BY 1,2""",
    )
    show(
        spark,
        "B  promotions whose window holds no legacy-named view at all",
        f"""SELECT count(*) AS promos,
                   sum(CASE WHEN legacy_views = 0 THEN 1 ELSE 0 END) AS promos_showing_zero_views
            FROM (SELECT p.promo_code,
                         count(CASE WHEN e.source_system = 'legacy' AND e.event_type = 'view' THEN 1 END) AS legacy_views
                  FROM {t("promotions")} p LEFT JOIN {t("events")} e
                    ON e.event_ts >= p.starts_at AND e.event_ts < p.ends_at GROUP BY p.promo_code)""",
    )

    # ---- C: the re-sent file ----------------------------------------------------
    resend = f"{cfg.clickstream_dir}/ingest_date=2026-02-16/part-00001-resend.parquet"
    rs = spark.read.schema(schemas.struct(schemas.PLATFORM_CLICK)).parquet(resend)
    rs.createOrReplaceTempView("resend_rows")
    show(
        spark,
        "C  re-sent rows per event day vs the kept events of that day",
        f"""SELECT r.d AS event_day, r.resent_rows, k.kept_events,
                   round(r.resent_rows * 100.0 / k.kept_events, 1) AS inflation_pct_if_counted
            FROM (SELECT to_date(event_ts) d, count(*) resent_rows FROM resend_rows GROUP BY 1) r
            JOIN (SELECT to_date(event_ts) d, count(*) kept_events FROM {t("events")}
                  WHERE event_ts >= '2026-02-08' AND event_ts < '2026-02-14' GROUP BY 1) k ON k.d = r.d
            ORDER BY 1""",
    )
    show(
        spark,
        "C  promotions that start inside the re-sent days (views, purchases counted twice if the file is kept)",
        f"""SELECT p.promo_code, p.category, p.starts_at,
                   count(CASE WHEN r.event_type = 'view' THEN 1 END) AS resent_views,
                   count(CASE WHEN r.event_type = 'purchase' THEN 1 END) AS resent_purchases
            FROM {t("promotions")} p LEFT JOIN resend_rows r
              ON r.event_ts >= p.starts_at AND r.event_ts < p.ends_at
            WHERE p.starts_at >= '2026-02-08' AND p.starts_at < '2026-02-14' GROUP BY 1,2,3 ORDER BY 3""",
    )

    show(
        spark,
        "C  comparison windows (not promotions) that touch the re-sent days 10-12 Feb 2026",
        f"""SELECT promo_code, offset_weeks, w_start, included, excluded_reason FROM {t("promotion_windows")}
             WHERE offset_weeks <> 0 AND w_start < '2026-02-13' AND w_end > '2026-02-10' ORDER BY w_start""",
    )

    # ---- D: November 2025 exported twice ------------------------------------------
    raw_nov = spark.read.schema(schemas.struct(schemas.ORDERS_PLATFORM)).parquet(
        f"{cfg.orders_dir}/export_date=2025-12-02/*.parquet"
    )
    raw_nov.select(
        "order_id",
        "line_no",
        F.col("status").alias("status_first_export"),
        F.col("quantity").alias("q1"),
        F.col("unit_price_ghs").alias("p1"),
        F.col("discount_ghs").alias("d1"),
    ).createOrReplaceTempView("first_export")
    show(
        spark,
        "D  the all-category day-long promotions",
        f"SELECT promo_code, promo_name, starts_at, ends_at FROM {t('promotions')} WHERE is_all_categories ORDER BY 3",
    )
    show(
        spark,
        "D  November 2025: statuses of the 220,811 lines in the two exports",
        f"""SELECT f.status_first_export, o.status AS status_later_export, count(*) AS lines
             FROM first_export f JOIN {t("order_lines")} o USING (order_id, line_no)
             GROUP BY 1,2 ORDER BY 1,2""",
    )
    show(
        spark,
        "D  Black Friday 2025: net revenue counted once (latest export), twice (both exports kept), "
        "and from the first export only",
        f"""SELECT p.promo_code,
                    round(sum(CASE WHEN o.status IN ({rev}) THEN o.quantity*o.unit_price_ghs - o.discount_ghs END)) AS net_latest_export,
                    round(sum(CASE WHEN o.status IN ({rev}) THEN o.quantity*o.unit_price_ghs - o.discount_ghs END)
                        + sum(CASE WHEN f.status_first_export IN ({rev}) THEN f.q1*f.p1 - f.d1 END)) AS net_both_exports_kept,
                    round(sum(CASE WHEN f.status_first_export IN ({rev}) THEN f.q1*f.p1 - f.d1 END)) AS net_first_export_only
             FROM {t("promotions")} p
             JOIN {t("order_lines")} o ON o.order_ts >= p.starts_at AND o.order_ts < p.ends_at
             JOIN first_export f ON f.order_id = o.order_id AND f.line_no = o.line_no
             WHERE p.is_all_categories AND p.starts_at >= '2025-11-01' AND p.starts_at < '2025-12-01'
             GROUP BY p.promo_code""",
    )

    # ---- E: promotion discount missing on app orders ---------------------------------
    show(
        spark,
        "E  discount on FS2603A lines, before and after Finance's corrections (tagged snapshots)",
        f"""SELECT 'before' AS version, count(*) AS lines, round(sum(discount_ghs), 2) AS discount_ghs
             FROM {t("order_lines")} VERSION AS OF 'finance_corrections_before' WHERE promo_code = 'FS2603A'
             UNION ALL
             SELECT 'after', count(*), round(sum(discount_ghs), 2)
             FROM {t("order_lines")} VERSION AS OF 'finance_corrections_after' WHERE promo_code = 'FS2603A'""",
    )
    show(
        spark,
        "E  FS2603A window net revenue (delivered + pending), before and after",
        f"""SELECT v, round(sum(net)) AS net_revenue_ghs FROM (
               SELECT 'before' v, quantity*unit_price_ghs - discount_ghs net, order_ts, category, status
               FROM {t("order_lines")} VERSION AS OF 'finance_corrections_before'
               UNION ALL
               SELECT 'after', quantity*unit_price_ghs - discount_ghs, order_ts, category, status
               FROM {t("order_lines")} VERSION AS OF 'finance_corrections_after') x
             JOIN {t("promotions")} p ON x.order_ts >= p.starts_at AND x.order_ts < p.ends_at
               AND (p.is_all_categories OR x.category = p.category)
             WHERE p.promo_code = 'FS2603A' AND x.status IN ({rev}) GROUP BY v ORDER BY v DESC""",
    )
    show(
        spark,
        "E  all corrections: discount before/after over every line, split by what the line is now",
        f"""SELECT o.status, count(*) AS corrected_lines, round(sum(a.discount_ghs - b.discount_ghs), 2) AS extra_discount_ghs
             FROM {t("order_lines")} VERSION AS OF 'finance_corrections_after' a
             JOIN {t("order_lines")} VERSION AS OF 'finance_corrections_before' b USING (order_id, line_no)
             JOIN {t("order_lines")} o USING (order_id, line_no)
             WHERE a.discount_ghs <> b.discount_ghs GROUP BY o.status ORDER BY 1""",
    )

    # ---- comparison windows ----------------------------------------------------------------
    show(
        spark,
        "W  comparison windows (every offset except the promotion's own): used, or why not",
        f"""SELECT coalesce(excluded_reason, 'used') AS outcome, count(*) AS windows
             FROM {t("promotion_windows")} WHERE offset_weeks <> 0 GROUP BY 1 ORDER BY 2 DESC""",
    )
    show(
        spark,
        "W  windows excluded as dark days",
        f"""SELECT promo_code, offset_weeks, w_start FROM {t("promotion_windows")}
             WHERE excluded_reason = 'dark_day' ORDER BY w_start""",
    )
    show(
        spark,
        "P  pending part of the Black Friday promotions' net revenue",
        f"""SELECT promo_code, net_revenue_ghs, of_which_pending_ghs,
                    round(of_which_pending_ghs * 100.0 / net_revenue_ghs, 1) AS pending_pct
             FROM {t("promotion_performance")} WHERE promo_code LIKE 'BLACKFRI%' ORDER BY starts_at""",
    )

    # ---- pending ---------------------------------------------------------------------
    show(
        spark,
        "P  pending share of revenue-status net, last six months and Black Friday windows",
        f"""SELECT date_format(order_ts, 'yyyy-MM') AS month,
                    round(sum(CASE WHEN status = 'pending' THEN quantity*unit_price_ghs - discount_ghs END) /
                          sum(quantity*unit_price_ghs - discount_ghs) * 100, 1) AS pending_pct_of_net
             FROM {t("order_lines")} WHERE status IN ({rev}) GROUP BY 1 ORDER BY 1 DESC""",
        8,
    )
    show(
        spark,
        "P  how lines end up, once old enough to be settled (older than 14 days at export)",
        f"""SELECT status, count(*) AS lines, round(count(*)*100.0/sum(count(*)) OVER (), 1) AS pct
             FROM {t("order_lines")} WHERE datediff(source_export_date, to_date(order_ts)) > 14 GROUP BY 1 ORDER BY 2 DESC""",
    )
    show(
        spark,
        "P  value of lines still pending, all history",
        f"""SELECT count(*) AS pending_lines, round(sum(quantity*unit_price_ghs - discount_ghs)) AS pending_net_ghs
             FROM {t("order_lines")} WHERE status = 'pending'""",
    )

    # ---- G: the reseller -----------------------------------------------------------------
    show(
        spark,
        "G  bulk lines (quantity >= threshold): share of net revenue, overall",
        f"""SELECT round(sum(CASE WHEN is_bulk_line THEN quantity*unit_price_ghs - discount_ghs END) * 100.0 /
                    sum(quantity*unit_price_ghs - discount_ghs), 1) AS bulk_pct_of_net,
                    count(DISTINCT CASE WHEN is_bulk_line THEN customer_id END) AS customers_with_bulk_lines
             FROM {t("order_lines")} WHERE status IN ({rev})""",
    )
    show(
        spark,
        "G  promotions where bulk lines are the largest share of the net revenue (top 6)",
        f"""SELECT promo_code, net_revenue_ghs, of_which_bulk_lines_ghs,
                    round(of_which_bulk_lines_ghs * 100.0 / net_revenue_ghs, 1) AS bulk_pct
             FROM {t("promotion_performance")} WHERE net_revenue_ghs > 0 ORDER BY bulk_pct DESC""",
        6,
    )

    # ---- J: seasonal regimes ---------------------------------------------------------------
    show(
        spark,
        "J  orders per day: 1-24 December, 1-10 January, all other days",
        f"""SELECT CASE WHEN month(d)=12 AND dayofmonth(d)<=24 THEN 'dec 1-24'
                         WHEN month(d)=1 AND dayofmonth(d)<=10 THEN 'jan 1-10' ELSE 'other days' END AS regime,
                    count(*) AS days, round(avg(orders)) AS orders_per_day
             FROM (SELECT to_date(order_ts) d, count(DISTINCT order_id) orders FROM {t("order_lines")} GROUP BY 1)
             WHERE d >= '2024-10-01' GROUP BY 1 ORDER BY 3 DESC""",
    )

    # ---- rejects summary -------------------------------------------------------------------------
    show(
        spark,
        "R  every excluded row, by source and reason",
        f"SELECT source, reason, count(*) AS rows FROM {t('rejects')} GROUP BY 1,2 ORDER BY 1,3 DESC",
    )
    spark.stop()


if __name__ == "__main__":
    main()
