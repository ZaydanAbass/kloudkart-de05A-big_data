"""Read-only state report: what the last runs did and what each table holds.

    spark-submit status.py --dataset history [--runs 3] [--snapshots 5]

It changes nothing. The runbook uses it first, always: it shows
  1. the last runs from the run ledger, and any step that STARTED but never
     COMMITTED or FAILED (a job killed mid-write looks exactly like that);
  2. the latest snapshots of each fact table (Iceberg's own history: a write that
     was killed before its commit leaves no snapshot);
  3. row counts, and the table's tags (evidence snapshots kept from expiry);
  4. a staged order-lines result that the gate refused to publish (branch 'audit').
"""

from __future__ import annotations

import argparse

import gate
from config import Settings
from pyspark.sql import functions as F
from spark_session import build_session

FACTS = ("events", "order_lines", "rejects", "finance_corrections", "promotion_performance")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", default=None)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--snapshots", type=int, default=5)
    args = ap.parse_args()
    cfg = Settings.from_env(dataset=args.dataset)
    spark = build_session("kk-status")
    spark.sparkContext.setLogLevel("ERROR")
    ledger = spark.table(cfg.table("run_ledger"))

    runs = [
        r["run_id"]
        for r in (
            ledger.filter(F.col("scope") != "maintenance")
            .select("run_id")
            .distinct()
            .orderBy(F.col("run_id").desc())
            .limit(args.runs)
            .collect()
        )
    ]
    print(f"\n== last {len(runs)} run(s) of {cfg.dataset} (newest first)")
    for run_id in runs:
        rows = ledger.filter(F.col("run_id") == run_id).orderBy("recorded_at").collect()
        print(f"\nrun {run_id}  scope={rows[0]['scope']}")
        closed = {(r["step"]) for r in rows if r["status"] in ("committed", "failed")}
        for r in rows:
            if r["status"] == "started":
                if r["step"] not in closed:
                    print(
                        f"  {r['recorded_at']:%H:%M:%S}  {r['step']:22s} STARTED, NEVER FINISHED  <-- killed or still running"
                    )
            else:
                extra = f" snapshot={r['snapshot_id']}" if r["snapshot_id"] else ""
                note = f" {r['message']}" if r["message"] else ""
                rowsn = f" rows={r['rows']:,}" if r["rows"] is not None else ""
                print(f"  {r['recorded_at']:%H:%M:%S}  {r['step']:22s} {r['status']:9s}{rowsn}{extra}{note}")

    print("\n== tables")
    for name in FACTS:
        t = cfg.table(name)
        if not spark.catalog.tableExists(t):
            # a first build killed early has not created every table yet; the report must still work
            print(f"\n{name}: table does not exist yet")
            continue
        n = spark.table(t).count()
        print(f"\n{name}: {n:,} rows")
        for s in spark.sql(
            f"SELECT committed_at, snapshot_id, operation FROM {t}.snapshots "
            f"ORDER BY committed_at DESC LIMIT {args.snapshots}"
        ).collect():
            print(f"  snapshot {s['snapshot_id']}  {s['committed_at']:%Y-%m-%d %H:%M:%S}  {s['operation']}")
        tags = [r["name"] for r in spark.sql(f"SELECT name FROM {t}.refs WHERE type = 'TAG'").collect()]
        if tags:
            print(f"  tags: {', '.join(tags)}")
        if name == "order_lines" and (staged := gate.pending_branch(spark, cfg)):
            print(
                f"  STAGED RESULT NOT PUBLISHED: branch '{gate.BRANCH}' holds snapshot {staged}, left by a run "
                "the gate stopped (runbooks/recovery.md, section 8)"
            )
    spark.stop()


if __name__ == "__main__":
    main()
