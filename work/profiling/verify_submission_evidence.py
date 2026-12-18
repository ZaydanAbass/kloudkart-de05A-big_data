"""Verify the saved February benchmark snapshots and exercise expiry on scratch data.

Run with Spark:
    spark-submit /home/jovyan/work/profiling/verify_submission_evidence.py
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
import time
from collections import defaultdict
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "jobs"))
import tables  # noqa: E402
from config import Settings  # noqa: E402
from ledger import Ledger  # noqa: E402
from maintain_tables import maintain  # noqa: E402
from spark_session import build_session  # noqa: E402

# IDs recorded in the 16 Dec v9 full rebuild and final February warm run.
BENCHMARK_SNAPSHOTS = (
    ("events", "event_ts", 5347617310087798883, 4514296700523842391),
    ("order_lines", "order_ts", 2854395757810212846, 6656614103518313904),
)


def snapshot_months(spark, table: str, timestamp: str, snapshot: int) -> tuple[dict, dict]:
    df = spark.sql(f"SELECT *, _file AS audit_file FROM {table} VERSION AS OF {snapshot}")
    content = [F.col(column) for column in df.columns if column != "audit_file"]
    file_stats = (
        df.groupBy(F.date_format(timestamp, "yyyy-MM").alias("month"), "audit_file")
        .agg(F.count("*").alias("rows"), F.sum(F.xxhash64(*content).cast("decimal(38,0)")).alias("checksum"))
        .collect()
    )
    counts = defaultdict(int)
    checksums = defaultdict(int)
    files = defaultdict(set)
    for row in file_stats:
        counts[row.month] += row.rows
        checksums[row.month] += int(row.checksum)
        files[row.month].add(row.audit_file)
    return {month: (counts[month], checksums[month]) for month in counts}, dict(files)


def verify_month(spark) -> None:
    cfg = Settings.from_env(dataset="history")
    month = "2026-02"
    for name, timestamp, full_snapshot, month_snapshot in BENCHMARK_SNAPSHOTS:
        before, before_files = snapshot_months(spark, cfg.table(name), timestamp, full_snapshot)
        after, after_files = snapshot_months(spark, cfg.table(name), timestamp, month_snapshot)
        differing_months = {
            key for key in before_files.keys() | after_files.keys()
            if before_files.get(key) != after_files.get(key)
        }
        if before != after or len(before) != 24 or differing_months != {month}:
            raise RuntimeError(
                f"{name} differs: content match={before == after}, changed file months={differing_months}"
            )
        print(
            f"{name}: full snapshot {full_snapshot}, February snapshot {month_snapshot}; "
            f"{len(before)} months have the same row counts and content hashes; "
            f"February {after[month][0]:,} rows; only February file paths changed.",
            flush=True,
        )


def verify_expiry(spark) -> None:
    run_id = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    cfg = Settings.from_env(dataset=f"rubric-expiry-{run_id}")
    tables.ensure_tables(spark, cfg)
    name = "expiry_probe"
    table = cfg.table(name)
    spark.sql(f"CREATE TABLE {table} (id BIGINT) USING iceberg")
    spark.sql(f"INSERT INTO {table} VALUES (10)")
    tag_id = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]
    spark.sql(f"ALTER TABLE {table} CREATE TAG evidence_keep AS OF VERSION {tag_id}")
    spark.sql(f"INSERT OVERWRITE {table} VALUES (20)")
    obsolete_id = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]
    spark.sql(f"INSERT OVERWRITE {table} VALUES (30)")

    # The maintenance SQL cutoff is rounded down to a whole second.
    time.sleep(2)
    ledger = Ledger(spark, cfg, run_id, "expiry evidence")
    maintain(spark, cfg, ledger, name, apply=True, retain_last=1, max_age_days=0, orphan_hours=72)

    retained = {row.snapshot_id for row in spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").collect()}
    current = spark.table(table).first()[0]
    tagged = spark.sql(f"SELECT id FROM {table} VERSION AS OF 'evidence_keep'").first()[0]
    if obsolete_id in retained or tag_id not in retained or (current, tagged) != (30, 10):
        raise RuntimeError(f"Unexpected expiry results for {table}: {retained}, current={current}, tagged={tagged}")
    print(
        f"Expiry verified on scratch table {table}; obsolete snapshot {obsolete_id} removed; "
        f"tagged snapshot {tag_id} still returns {tagged}; current result is {current}.",
        flush=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=("month", "expiry"), help="Run one verification")
    args = parser.parse_args()
    spark = build_session("kk-verify-submission")
    spark.sparkContext.setLogLevel("ERROR")
    print(f"application_id={spark.sparkContext.applicationId}", flush=True)
    try:
        if args.only != "expiry":
            verify_month(spark)
        if args.only != "month":
            verify_expiry(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
