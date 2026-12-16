"""Table maintenance for the curated Iceberg tables.

    spark-submit maintain_tables.py --dataset history            # report + compact, destructive steps listed only
    spark-submit maintain_tables.py --dataset history --apply    # also expire snapshots and delete orphan files
    spark-submit maintain_tables.py --dataset history --list-only   # change nothing: no compaction, no deletion

Per table, in this order:
  1. report     files, size, snapshots, manifests
  2. compact    rewrite_data_files (bin-pack): merges small files; safe to repeat, the
                table's rows do not change
  3. manifests  rewrite_manifests
  4. expire     expire_snapshots: drops snapshots beyond the newest N AND older than the
                age limit. Snapshots held by a tag or branch are never expired, so the
                evidence snapshots (tags) survive.
  5. orphans    remove_orphan_files: deletes files no snapshot references and that are
                older than the minimum age (a younger one may belong to a write in
                flight).

Steps 4 and 5 delete data and cannot be undone, so without --apply they only list
what they would remove. Run maintenance when no other job is writing: the hadoop
catalog allows a single writer.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os

import tables
from config import Settings
from ledger import Ledger
from pyspark.sql import SparkSession
from spark_session import build_session

CURATED = (
    "events",
    "order_lines",
    "rejects",
    "reconciliation",
    "finance_corrections",
    "promotion_windows",
    "promotion_performance",
    "products",
    "promotions",
    "run_ledger",
)


def _stats(spark: SparkSession, table: str) -> dict:
    f = spark.sql(
        f"SELECT count(*) AS n, coalesce(sum(file_size_in_bytes),0) AS b, "
        f"coalesce(min(file_size_in_bytes),0) AS lo FROM {table}.files"
    ).first()
    return {
        "files": f["n"],
        "mb": round(f["b"] / 1048576, 1),
        "smallest_kb": round(f["lo"] / 1024),
        "snapshots": spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0],
        "manifests": spark.sql(f"SELECT count(*) FROM {table}.manifests").first()[0],
    }


def _fmt(s: dict) -> str:
    return (
        f"files={s['files']} size={s['mb']}MB smallest={s['smallest_kb']}KB "
        f"snapshots={s['snapshots']} manifests={s['manifests']}"
    )


def _expiry_candidates(spark, table: str, retain_last: int, cutoff: dt.datetime) -> list:
    """Snapshots expire_snapshots would drop: not among the newest N, older than the
    cutoff, and not the target of any tag or branch."""
    return [
        r["snapshot_id"]
        for r in spark.sql(f"""
        SELECT snapshot_id FROM (
          SELECT snapshot_id, committed_at,
                 row_number() OVER (ORDER BY committed_at DESC) AS recency
          FROM {table}.snapshots)
        WHERE recency > {retain_last} AND committed_at < TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}'
          AND snapshot_id NOT IN (SELECT snapshot_id FROM {table}.refs)""").collect()
    ]


# Iceberg's SQL procedure refuses an orphan-file age under 24 h, because a younger
# file may belong to a write that is still running. After a killed job the
# orphans ARE younger than that, so recovery needs the Action API, which takes any
# age: the operator, not the code, asserts that nothing is writing. For those short
# intervals the dry run below lists unreferenced files under the table's data
# folder itself, since the procedure will not even list them.
_PROCEDURE_MIN_HOURS = 24


def _local(path: str) -> str:
    return path[5:] if path.startswith("file:") else path


def _short_interval_orphans(spark, table: str, cutoff: dt.datetime) -> list[str]:
    location = [
        r["data_type"] for r in spark.sql(f"DESCRIBE EXTENDED {table}").collect() if r["col_name"] == "Location"
    ][0]
    referenced = {_local(r["file_path"]) for r in spark.sql(f"SELECT file_path FROM {table}.all_files").collect()}
    found = []
    for root, _, names in os.walk(os.path.join(_local(location), "data")):
        for n in names:
            if n.startswith("."):  # the local file system's checksum sidecars (.x.crc)
                continue
            path = os.path.join(root, n)
            modified = dt.datetime.fromtimestamp(os.path.getmtime(path), dt.UTC).replace(tzinfo=None)
            if path not in referenced and modified < cutoff:
                found.append(path)
    return sorted(found)


def _delete_orphans_action(spark, table: str, cutoff: dt.datetime) -> int:
    jvm, session = spark._jvm, spark._jsparkSession
    tbl = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(session, table)
    millis = int(cutoff.replace(tzinfo=dt.UTC).timestamp() * 1000)
    result = (
        jvm.org.apache.iceberg.spark.actions.SparkActions.get(session)
        .deleteOrphanFiles(tbl)
        .olderThan(millis)
        .execute()
    )
    return sum(1 for _ in result.orphanFileLocations())


def maintain(
    spark: SparkSession,
    cfg: Settings,
    ledger: Ledger,
    name: str,
    apply: bool,
    retain_last: int,
    max_age_days: int,
    orphan_hours: int,
    list_only: bool = False,
) -> None:
    table = cfg.table(name)
    ident = f"{cfg.namespace}.{name}"  # procedures take namespace.table
    cat = cfg.catalog
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    before = _stats(spark, table)
    print(f"\n== {name}\n   before: {_fmt(before)}", flush=True)

    if not list_only:
        with ledger.step(f"maintain:{name}:compact", table) as r:
            res = spark.sql(f"CALL {cat}.system.rewrite_data_files(table => '{ident}')").first()
            r["rows"] = None
            r["message"] = (
                f"rewritten_files={res['rewritten_data_files_count']} added_files={res['added_data_files_count']}"
            )
            print(f"   compact: {r['message']}", flush=True)
        with ledger.step(f"maintain:{name}:manifests", table) as r:
            res = spark.sql(f"CALL {cat}.system.rewrite_manifests(table => '{ident}')").first()
            r["message"] = f"rewritten_manifests={res[0]} added_manifests={res[1]}"
            print(f"   manifests: {r['message']}", flush=True)

    cutoff = now - dt.timedelta(days=max_age_days)
    cands = _expiry_candidates(spark, table, retain_last, cutoff)
    print(
        f"   expire: {len(cands)} snapshot(s) beyond newest {retain_last} and older than {max_age_days} d, not tagged",
        flush=True,
    )
    if apply and cands:
        with ledger.step(f"maintain:{name}:expire", table) as r:
            res = spark.sql(f"""CALL {cat}.system.expire_snapshots(table => '{ident}',
                older_than => TIMESTAMP '{cutoff:%Y-%m-%d %H:%M:%S}', retain_last => {retain_last})""").first()
            r["message"] = (
                f"deleted_data_files={res['deleted_data_files_count']} "
                f"deleted_manifests={res['deleted_manifest_files_count']}"
            )
            print(f"   expire applied: {r['message']}", flush=True)

    orphan_cut = now - dt.timedelta(hours=orphan_hours)
    short = orphan_hours < _PROCEDURE_MIN_HOURS
    if short:
        found = _short_interval_orphans(spark, table, orphan_cut)
    else:
        found = [
            r[0]
            for r in spark.sql(f"""CALL {cat}.system.remove_orphan_files(table => '{ident}',
            older_than => TIMESTAMP '{orphan_cut:%Y-%m-%d %H:%M:%S}', dry_run => true)""").collect()
        ]
    print(
        f"   orphans: {len(found)} unreferenced {'data ' if short else ''}file(s) older than "
        f"{orphan_hours} h{
            ' (short interval: the list covers data files only; applying also removes unreferenced metadata files)'
            if short
            else ''
        }",
        flush=True,
    )
    for path in found[:5]:
        print(f"            {path}", flush=True)
    if apply and found:
        with ledger.step(f"maintain:{name}:orphans", table) as r:
            if short:
                n = _delete_orphans_action(spark, table, orphan_cut)
            else:
                n = len(
                    spark.sql(f"""CALL {cat}.system.remove_orphan_files(table => '{ident}',
                    older_than => TIMESTAMP '{orphan_cut:%Y-%m-%d %H:%M:%S}')""").collect()
                )
            r["message"] = f"deleted_orphan_files={n}"
            print(f"   orphans removed: {n}", flush=True)
    print(f"   after:  {_fmt(_stats(spark, table))}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--apply", action="store_true", help="really expire snapshots and delete orphan files")
    ap.add_argument(
        "--list-only",
        action="store_true",
        help="change nothing: skip compaction and manifest rewrite, only list expiry and orphan candidates "
        "(use this first in an incident; a plain run compacts, which commits new snapshots)",
    )
    ap.add_argument("--tables", default=",".join(CURATED))
    ap.add_argument("--retain-last", type=int, default=None)
    ap.add_argument("--max-age-days", type=int, default=None)
    ap.add_argument(
        "--orphan-min-age-hours",
        type=int,
        default=None,
        help="lower this only when no job is writing (e.g. recovery after a killed write)",
    )
    args = ap.parse_args()
    if args.list_only and args.apply:
        ap.error("--list-only and --apply contradict each other")
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session(f"kk-maintain-{cfg.dataset}")
    spark.sparkContext.setLogLevel("ERROR")
    print(f"application_id={spark.sparkContext.applicationId} apply={args.apply}", flush=True)
    run_id = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%SZ")
    tables.ensure_tables(spark, cfg)
    ledger = Ledger(spark, cfg, run_id, "maintenance")
    for name in args.tables.split(","):
        maintain(
            spark,
            cfg,
            ledger,
            name,
            args.apply,
            args.retain_last if args.retain_last is not None else cfg.snapshot_retain_last,
            args.max_age_days if args.max_age_days is not None else cfg.snapshot_max_age_days,
            args.orphan_min_age_hours if args.orphan_min_age_hours is not None else cfg.orphan_min_age_hours,
            args.list_only,
        )
    spark.stop()


if __name__ == "__main__":
    main()
