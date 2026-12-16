"""Tuning experiments: each one switchable by name, so a before/after row in
runtime_report.md can be reproduced with one command.

    spark-submit build_curated.py --dataset history --exp listing,single-pass

With no --exp the job runs the adopted set (DEFAULT_ON below). ``--exp v1`` switches
every experiment off and reproduces the first version, the baseline each row of
runtime_report.md was measured against. An experiment that did not help stays in
this file, marked, so the failed attempt is not lost. The Spark settings come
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
rejects-once Builds on single-pass: the narrow pass also applies the row-local reasons
             (missing id, unknown type, outside the window), so one small cached
             result serves the curated table and the rejects table, and the raw files
             are not scanned again just to list the rejects.
dist-none    Write events without Iceberg's hash redistribution by month; each task
             writes the months it happens to hold.
fast-checks  Reconciliation on a numeric key (the ids are 'ev' + digits, verified by a
             pattern check on every run, with a fallback to the text key), one pass
             over the curated events for nulls, id shape and lag, and the id counts
             computed once and shared by the duplicate check and the anti join.
snappy       Write events and order lines with snappy instead of Iceberg's default
             zstd: faster to write, larger on disk. A file-layout experiment.
aqe-off      Switch adaptive query execution off (Spark's default is on). Measured on the
             one-month reprocess; hypotheses are in profiling/experiments_aqe_shuffle.md.
shuffle-50   spark.sql.shuffle.partitions 50 instead of the default 200.
shuffle-800  spark.sql.shuffle.partitions 800 instead of the default 200.
"""

from __future__ import annotations

_CONF = {
    "listing": {"spark.sql.sources.parallelPartitionDiscovery.threshold": "100000"},
    "aqe-off": {"spark.sql.adaptive.enabled": "false"},
    "shuffle-50": {"spark.sql.shuffle.partitions": "50"},
    "shuffle-800": {"spark.sql.shuffle.partitions": "800"},
}
KNOWN = {
    "listing",
    "single-pass",
    "rejects-once",
    "dist-none",
    "fast-checks",
    "snappy",
    "aqe-off",
    "shuffle-50",
    "shuffle-800",
}
# Adopted after measurement (runtime_report.md, ADR-004): rejects-once cut the events-only
# run by about 170 s (x0 755 s to x7 578 s; 260 s with listing, x5 496 s); fast-checks cut the checks by about 35 s and removed their spill.
# Not in the adopted set: listing (alone it changed nothing: +29 s; beside the narrow passes it saved
# 60 s in x3 against x2 and 82 s in x5 against x7, so it is a further gain that the final
# timings do not include), dist-none (slower), snappy (2.6% faster overall,
# events table 38% larger on disk: 2,275 against 1,653 MB), single-pass (superseded by
# rejects-once). Figures: work/profiling/results/run_summaries.md and stages_*.md.
# shuffle-50 was added last, after the gate was built, to bring the one-month reprocess under its target
# (hypotheses written first: work/profiling/experiments_shuffle50_adoption.md; results there).
DEFAULT_ON = {"rejects-once", "fast-checks", "shuffle-50"}
_active: set[str] = set()


def activate(names: str | None) -> None:
    if names is None:
        _active.update(DEFAULT_ON)
        return
    wanted = {n for n in names.split(",") if n and n != "v1"}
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
