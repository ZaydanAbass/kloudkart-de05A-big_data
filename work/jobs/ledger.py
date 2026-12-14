"""Run ledger: one row when a step starts, one when it commits.

A job killed mid-write leaves a 'started' row with no matching 'committed' row,
which is exactly what runbooks/recovery.md looks for. Together with the Iceberg
snapshot history it shows what state each table is in.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (LongType, StringType, StructField, StructType,
                               TimestampType)

import tables
from config import Settings

_SCHEMA = StructType([
    StructField("run_id", StringType(), False), StructField("step", StringType(), False),
    StructField("scope", StringType(), False), StructField("status", StringType(), False),
    StructField("recorded_at", TimestampType(), False), StructField("rows", LongType(), True),
    StructField("snapshot_id", LongType(), True), StructField("message", StringType(), True),
])


class Ledger:
    def __init__(self, spark: SparkSession, cfg: Settings, run_id: str, scope: str):
        self.spark, self.cfg, self.run_id, self.scope = spark, cfg, run_id, scope
        self.table = cfg.table("run_ledger")

    def _write(self, step, status, rows=None, snapshot_id=None, message=None):
        row = (self.run_id, step, self.scope, status, datetime.now(timezone.utc),
               rows, snapshot_id, message)
        self.spark.createDataFrame([row], _SCHEMA).writeTo(self.table).append()

    @contextmanager
    def step(self, name: str, target_table: str | None = None):
        """Wrap one write. The caller sets ``result['rows']`` (and optionally
        ``result['message']``) before leaving."""
        result: dict = {"rows": None, "message": None}
        self._write(name, "started")
        t0 = time.time()
        try:
            yield result
        except BaseException as exc:  # includes KeyboardInterrupt: record, then re-raise
            self._write(name, "failed", message=f"{type(exc).__name__}: {str(exc)[:300]}")
            raise
        snap = tables.latest_snapshot_id(self.spark, target_table) if target_table else None
        self._write(name, "committed", result["rows"], snap, result["message"])
        print(f"[{name}] {time.time() - t0:,.1f}s rows={result['rows']} snapshot={snap}", flush=True)
