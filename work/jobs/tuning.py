"""Tuning experiments: each one switchable by name, so a before/after row in
runtime_report.md can be reproduced with one command.

    spark-submit build_curated.py --dataset history --exp listing,single-pass

With no --exp the job behaves as the first version (v1). Every experiment here is
a change measured against that v1 baseline; an experiment that did not help stays
in this file, marked, so the failed attempt is not lost. The Spark settings come
from the visible ``extra_conf`` of the session, never from a shared config file.

Experiments
-----------
listing      Stop Spark re-listing the 9,199 raw files in parallel. The job already
             lists them (glob) and passes the paths; with more than 32 paths Spark
             starts a 9,199-task job just to list them again, once per read.
single-pass  Find the extra copies of duplicated events from a narrow projection
             (id, arrival, file, row) ONCE, then drop them from the wide read with a
             broadcast anti join. v1 shuffles every column of 108M rows twice (once
             to write, once for the rejects).
dist-none    Write events without Iceberg's hash redistribution by month; each task
             writes the months it happens to hold.
"""

from __future__ import annotations

_CONF = {
    "listing": {"spark.sql.sources.parallelPartitionDiscovery.threshold": "100000"},
}
KNOWN = {"listing", "single-pass", "dist-none"}
_active: set[str] = set()


def activate(names: str | None) -> None:
    wanted = {n for n in (names or "").split(",") if n}
    unknown = wanted - KNOWN
    if unknown:
        raise SystemExit(f"unknown experiment(s) {sorted(unknown)}; known: {sorted(KNOWN)}")
    _active.update(wanted)


def enabled(name: str) -> bool:
    return name in _active


def spark_conf() -> dict[str, str]:
    conf: dict[str, str] = {}
    for name in _active:
        conf.update(_CONF.get(name, {}))
    return conf


def describe() -> str:
    return ",".join(sorted(_active)) or "none (v1 behaviour)"
