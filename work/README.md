# Lab 5A: Kloud Kart history pipeline (Spark + Iceberg)

Rebuilds the curated, reconciled history of Kloud Kart's two years of events and orders from the raw exports, produces the per-promotion results, and keeps the evidence for the decisions. The lab's own environment notes are in the README one folder up; this file covers what was built on top of it.

## Prerequisites

- Docker Desktop (or Docker Engine with Compose v2) running, about 8 GB of free memory and 12 GB of free disk (see the lab README one folder up).
- Python 3.13 is provided by the container image (pinned in `../.python-version`); nothing is installed on the host to run the pipeline.
- A filled-in `.env` in the repository root: copy `../.env.example` and set `COHORT` and a `JUPYTER_TOKEN` of your own. `.env` is never committed.

## Rebuild from a clean clone

From the repository root, with only `.env` filled in:

```bash
work/run_all.sh          # the full two-year history; generates the raw exports first if the data volume is empty (20 to 40 minutes), then the curated rebuild and the remaining report and maintenance steps
work/run_all.sh dev      # the small development copy, for a quick check
```

`run_all.sh` encodes the order: start the container and wait until it is healthy; generate the raw exports with the lab's `generate_history.py` if the folder is empty; `jobs/build_curated.py` (dimensions, events, order lines through the check-before-publish gate, Finance's corrections, reconciliation checks); `jobs/promo_performance.py`; a report-only `jobs/maintain_tables.py --list-only`; `jobs/status.py`. A failed check or a refused publish stops the run with a non-zero exit code.

Settings are read from environment variables prefixed `KK_` (see `jobs/config.py`); nothing needs setting for the default history. Nothing in this pipeline writes to the raw exports (`history`). The Spark container mounts the data volume writable, because the lab's generator writes there; the Pandas container mounts it read-only. Rehearsals and volume tests write only to separate copies (`drill`, `scale-*`, `scale-3x-copy`).

## Tested on

- 16 December 2026, clean clone of commit `fa10ada` (branch `docs/consistency-fixes-and-triple-volume`): `work/run_all.sh dev` with only `.env` filled in ran to exit 0, all checks passed, and the curated tables' fingerprints match the real environment (`profiling/results/clean_clone_test_20261216.md`). The [18 Dec full-history benchmark](runtime_report.md#18-dec-full-rebuild-results) measured the curated rebuild separately from raw generation and the later report and maintenance steps. Its warm median was 18m 03s, and the slowest run took 19m 05s.
- The final commit on `main` after merge is recorded in the submission message, because a commit cannot name its own hash.

## Where to look

| What | File |
|---|---|
| What is wrong with the data, ranked, with numbers | [data_findings.md](data_findings.md) |
| Decisions | [ADR-001 Spark on one machine](decisions/ADR-001-spark-on-one-machine.md), [ADR-002 table layout](decisions/ADR-002-table-layout.md), [ADR-003 duplicates, re-exports, corrections](decisions/ADR-003-duplicates-reexports-corrections.md), [ADR-004 uneven work and tuning](decisions/ADR-004-uneven-work-and-tuning.md), [ADR-005 app order clock](decisions/ADR-005-app-order-clock.md) |
| Timings against the two targets, with the Spark evidence | [runtime_report.md](runtime_report.md); every run in [profiling/results/run_summaries.md](profiling/results/run_summaries.md) (generated) |
| Snapshot verification and expiry test | [February snapshot comparison](profiling/results/verify_submission_evidence_20261218.txt), [actual scratch-table expiry](profiling/results/verify_submission_expiry_20261218.txt) |
| Memo to the client | [client_memo.md](client_memo.md) |
| Improvement beyond the brief: check before publish | [improvement.md](improvement.md) (code: `jobs/gate.py`) |
| Recovery runbook, written before the drills | [runbooks/recovery.md](runbooks/recovery.md) |
| Post-mortems of the two drills (rehearsals) | [05A-1 killed write](postmortems/05A-1-killed-write.md), [05A-2 changed column](postmortems/05A-2-changed-column.md) |

Per the lab README, the ADRs and reports live in `work/`, which is the folder the container mounts.

## Reproduce a timing

```bash
work/profiling/measure_spark.sh <label> build_curated.py --dataset history                                   # full rebuild
work/profiling/measure_spark.sh <label> build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks   # one month
python work/profiling/summarise_runs.py                                                                      # rebuilds run_summaries.md
```

Each run leaves its summary, log and CPU and memory samples in `profiling/results/`. Run one job at a time, with the history server stopped and the laptop on AC power.

## Drills

The two rehearsals ran on a scratch copy of the development exports (`drills/`), which has since been removed. To repeat them, copy the `dev` folder to `/tmp/kk_drill/drill` inside the container, then run `drills/drill1_kill_mid_write.sh` or `drills/test_gate_pesewas.sh` with `KK_DATA_ROOT=/tmp/kk_drill`, as their headers say. Never point them at the real raw volume.

## Notes

- The image ships Spark 4.1.2; the Learning Path names 4.1.3 (to flag to the instructor). Iceberg 1.11.0.
- The container limits (4 CPUs and 6 GB for Spark, 2 CPUs and 2 GB for the Pandas baseline) are those of the supplied `docker-compose.yml`, unchanged. The supplied files in the repository root are untouched.
- Style: `../ruff.toml`; the supplied files are excluded.
