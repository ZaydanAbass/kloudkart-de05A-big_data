"""Curated Iceberg tables: names, columns and layout, defined once.

Layout choices here are the FIRST version, set before anything is measured:

* events are partitioned by month. A month holds about 4.5M events: large
  enough to avoid the small-file problem the raw feed has (9,000+ files), small
  enough that a one-month reprocess replaces exactly one partition.
* order_lines were first partitioned by month too. The mid-lab change moved them
  to days (about 7k-9k lines a day), so analysts can read the last 90 days by
  day without opening whole months. On the existing tables that change is made
  by evolve_order_lines.py (a metadata operation, no rebuild); the DDL below is
  what a table built from nothing gets. See ADR-002.
* Partitioning uses Iceberg's hidden transforms (months(ts), days(ts)), so queries
  filter on the timestamp itself and no helper column has to be kept in step.
* Compression, target file size and sort order are left at Iceberg's defaults
  until the file-layout experiments in runtime_report.md justify a change.

Every table is created with an explicit column list. Nothing is inferred.
Columns are nullable in the DDL on purpose: the not-null rules are asserted by
checks.py after each write, where a violation is reported with counts instead of
failing a task half-way through a large write.
"""

from __future__ import annotations

from config import Settings
from pyspark.sql import SparkSession

_PROPS = "TBLPROPERTIES ('format-version' = '2')"

_EVENTS = """
CREATE TABLE IF NOT EXISTS {t} (
  event_id       STRING    COMMENT 'unique across both exporters',
  session_id     STRING,
  customer_id    STRING    COMMENT 'C + 7 digits; NULL for anonymous browsing',
  product_id     INT       COMMENT 'NULL for search events',
  event_type     STRING    COMMENT 'view | add_to_cart | search | wishlist | purchase',
  event_ts       TIMESTAMP COMMENT 'UTC',
  price_ghs      DECIMAL(12,2),
  device         STRING,
  city           STRING,
  referrer       STRING,
  order_id       STRING    COMMENT 'set on purchase events only',
  app_version    STRING    COMMENT 'platform exporter only',
  source_system  STRING    COMMENT 'legacy | platform',
  ingest_date    DATE      COMMENT 'folder date; platform exporter only'
) USING iceberg PARTITIONED BY (months(event_ts)) {props}"""

_ORDER_LINES = """
CREATE TABLE IF NOT EXISTS {t} (
  order_id              STRING   ,
  line_no               INT      ,
  customer_id           STRING    COMMENT 'C + 7 digits',
  product_id            INT      ,
  category              STRING    COMMENT 'from the product catalogue',
  quantity              INT      ,
  unit_price_ghs        DECIMAL(12,2),
  discount_recorded_ghs DECIMAL(12,2) COMMENT 'as exported',
  discount_ghs          DECIMAL(12,2) COMMENT 'after Finance corrections',
  correction_reason     STRING    COMMENT 'Finance reason, set on every line that has a correction row; NULL otherwise',
  promo_code            STRING,
  order_ts              TIMESTAMP COMMENT 'UTC, gateway hour offset removed',
  order_ts_recorded     TIMESTAMP COMMENT 'as exported',
  order_ts_shift_hours  INT       COMMENT 'hours removed from the recorded time',
  channel               STRING   ,
  city                  STRING,
  status                STRING   ,
  exported_at           TIMESTAMP,
  source_export_date    DATE      COMMENT 'export the line was taken from (latest wins)',
  is_bulk_line          BOOLEAN  
) USING iceberg PARTITIONED BY (days(order_ts)) {props}"""

_REJECTS = """
CREATE TABLE IF NOT EXISTS {t} (
  source       STRING COMMENT 'events | order_lines | finance_corrections',
  row_key      STRING COMMENT 'event_id, or order_id|line_no',
  reason       STRING,
  scope_month  STRING COMMENT 'yyyy-MM of the row, for per-month reconciliation',
  src_file     STRING,
  run_id       STRING
) USING iceberg PARTITIONED BY (source, scope_month) {props}"""

_RECONCILIATION = """
CREATE TABLE IF NOT EXISTS {t} (
  run_id  STRING,
  scope   STRING COMMENT 'full | yyyy-MM',
  source  STRING,
  stage   STRING,
  rows    BIGINT,
  delta   BIGINT,
  reason  STRING
) USING iceberg {props}"""

_LEDGER = """
CREATE TABLE IF NOT EXISTS {t} (
  run_id       STRING   ,
  step         STRING   ,
  scope        STRING   ,
  status       STRING    COMMENT 'started | committed | failed',
  recorded_at  TIMESTAMP,
  rows         BIGINT,
  snapshot_id  BIGINT,
  message      STRING
) USING iceberg {props}"""

_DDL = {
    "events": _EVENTS,
    "order_lines": _ORDER_LINES,
    "rejects": _REJECTS,
    "reconciliation": _RECONCILIATION,
    "run_ledger": _LEDGER,
}

# Dimension and reference tables are small and replaced whole on every run.
DIMENSIONS = ("products", "promotions", "finance_corrections")


def ensure_tables(spark: SparkSession, cfg: Settings) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cfg.catalog}.{cfg.namespace}")
    for name, ddl in _DDL.items():
        spark.sql(ddl.format(t=cfg.table(name), props=_PROPS))
    # CREATE ... IF NOT EXISTS leaves an older table as it was; a table built before
    # the mid-lab change must be migrated, not written to with the new columns.
    if "correction_reason" not in spark.table(cfg.table("order_lines")).columns:
        raise SystemExit(
            f"{cfg.table('order_lines')} has no correction_reason column: "
            "run evolve_order_lines.py on this dataset first"
        )


def latest_snapshot_id(spark: SparkSession, table: str) -> int | None:
    """The table's current snapshot (the head of the main branch). Not the most
    recently committed one: after a rollback the newest snapshot is no longer current."""
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return row[0] if row else None
