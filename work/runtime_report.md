# Runtime report: full rebuild and one-month reprocess

See the [generated run summary](profiling/results/run_summaries.md) for the full timing history and [profiling results](profiling/results/) for the underlying logs and resource samples.

## 18 Dec full rebuild results

All four runs used `build_curated.py --dataset history` on the full scale-1.0 history. They ran sequentially on AC power with the Spark history server stopped and the container limited to 4 CPUs and 6 GiB. Each run started a separate Spark application, wrote new event and order-line snapshots, and passed the publish gate and reconciliation checks.

| Run | Wall time | Spark job time (s) | Peak MiB (sampled) | Spark application | Evidence |
|---|---:|---:|---:|---|---|
| Cold | **19m 05s** (1,145 s) | 1,119.9 | 5,942 | local-1797592742697 | [Timing](profiling/results/run_final-full-rebuild-20261218T111848Z-run1_20261218T111849Z.summary.txt) · [Spark output](profiling/results/run_final-full-rebuild-20261218T111848Z-run1_20261218T111849Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797592742697.md) |
| Warm 1 | **18m 14s** (1,094 s) | 1,072.5 | 6,003 | local-1797593888661 | [Timing](profiling/results/run_final-full-rebuild-20261218T111848Z-run2_20261218T113758Z.summary.txt) · [Spark output](profiling/results/run_final-full-rebuild-20261218T111848Z-run2_20261218T113758Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797593888661.md) |
| Warm 2 | **17m 50s** (1,070 s) | 1,050.9 | 6,061 | local-1797594984283 | [Timing](profiling/results/run_final-full-rebuild-20261218T111848Z-run3_20261218T115615Z.summary.txt) · [Spark output](profiling/results/run_final-full-rebuild-20261218T111848Z-run3_20261218T115615Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797594984283.md) |
| Warm 3 | **18m 03s** (1,083 s) | 1,065.7 | 5,983 | local-1797596056850 | [Timing](profiling/results/run_final-full-rebuild-20261218T111848Z-run4_20261218T121407Z.summary.txt) · [Spark output](profiling/results/run_final-full-rebuild-20261218T111848Z-run4_20261218T121407Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797596056850.md) |

**Warm median: 18m 03s (1,083 s). All four runs met the 20-minute target.** The median across all four runs was 1,088.5 s.

## 16 Dec February 2026 reprocess results

The final pipeline reprocessed February with `build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks`, the publish gate, and 50 shuffle partitions. Each run rewrote the month’s events and order lines, staged 209,168 order lines with zero gate violations, and passed reconciliation.

| Run | Wall time | Evidence |
|---|---:|---|
| Cold | 2m 42s (162 s) | [Timing](profiling/results/run_v9-shuffle50-month-2026-02-run1_20261216T153335Z.summary.txt) / [Spark output](profiling/results/run_v9-shuffle50-month-2026-02-run1_20261216T153335Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797435224952.md) |
| Warm 1 | 2m 44s (164 s) | [Timing](profiling/results/run_v9-shuffle50-month-2026-02-run2_20261216T153619Z.summary.txt) / [Spark output](profiling/results/run_v9-shuffle50-month-2026-02-run2_20261216T153619Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797435386724.md) |
| Warm 2 | 2m 38s (158 s) | [Timing](profiling/results/run_v9-shuffle50-month-2026-02-run3_20261216T153905Z.summary.txt) / [Spark output](profiling/results/run_v9-shuffle50-month-2026-02-run3_20261216T153905Z.stdout.txt) / [Spark UI stages](profiling/results/stages_local-1797435552240.md) |

**Warm median: 2m 41s (161 s). All three runs met the 3-minute target.** The median across all three was 162 s.

A read-only Iceberg time-travel check compared the 16 Dec adoption rebuild with the final warm February run. The 24 monthly row counts and content hashes matched for each fact table, including February's 4,419,701 events and 209,168 order lines. The data file paths outside February were identical. See the [snapshot verification](profiling/results/verify_submission_evidence_20261218.txt).

## Target

From the lab brief, on the lab machine with the container limits unchanged (a figure measured with raised limits does not count):

- **Full rebuild of the curated history in under 20 minutes (1,200 s).**
- **One month reprocessed in under 3 minutes (180 s).**
- Both at today's volume (scale 1.0: 107.9 M events and 5.3 M order lines over two years). The brief also asks whether the job needs distributed processing at three times that volume; the supplied generator refuses `--scale` above 2.0, so I predicted 3.0 from the 1.0 and 2.0 runs, wrote the predictions down, and then measured it on a tripled copy of the history (`profiling/experiments_triple_volume.md`).

## Method

- **Hardware and software.** Spark container 4 CPUs and 6 GB, no swap (`docker-compose.yml`, unchanged); Spark 4.1.2 in local mode, Iceberg 1.11.0, catalog `lake`. The Pandas baseline runs in the 2 CPU / 2 GB container with no swap. The Learning Path names Spark 4.1.3; the image has 4.1.2 (to flag to the instructor).
- **What was timed.** Host wall time for one `spark-submit` invocation, measured by `work/profiling/measure_spark.sh`. It includes Docker execution, Spark startup, and the wrapper detecting process exit. The wrapper also samples CPU and memory using `docker stats`. Full rebuild = `build_curated.py --dataset history` (dimensions, events, order lines, corrections, reconciliation checks). One month = `build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks`. Each run starts a fresh Spark JVM.
- **Cold and warm.** The first run in each series is cold. Later runs are warm, with operating-system and Docker file caches left in place. Both headline series ran on AC power, one Spark job at a time, with the history server stopped.
- **Timing scope.** Compare wall time with the targets. Individual step timers leave out startup and can omit work such as the narrow pass that finds rejected event rows.
- **Reproduce.**
  ```
  work/profiling/measure_spark.sh <label> build_curated.py --dataset history
  work/profiling/measure_spark.sh <label> build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks
  python work/profiling/summarise_runs.py          # rebuilds run_summaries.md
  python work/profiling/stage_report.py <application id>   # Spark UI evidence, from the history server
  ```
  Each run leaves `run_<label>_<time>.{summary,stdout,samples}` in `work/profiling/results/`; the summary holds the Spark application id that finds the run in the history server.

## Earlier timing and scale evidence

| Pipeline on the scale-1.0 history | Full rebuild | February reprocess |
|---|---:|---:|
| First version | 1,400 s | 197 s median, including the separate corrections step |
| Tuned, with order lines by month | 991 s cold, 1,004 s warm median | 144 s median |
| Final layout before the price check and publish gate, 15 Dec | 1,043 s cold | 155 s median |
| Publish gate and 200 shuffle partitions, 16 Dec (v8) | 1,135 s cold | 181 s median |
| Publish gate and 50 shuffle partitions, 16 Dec (v9) | 991 s cold | 162 s median |

The first-version February benchmark included the separate corrections step. Later February benchmarks timed events, order lines, and checks. The 16 Dec adoption runs compared v8 and v9 within the same session. All checks passed, the fingerprints of 48 table-months matched, and recorded full-rebuild spill fell from 462 MB to 229 MB in those runs. See the [16 Dec Spark task totals](profiling/results/task_totals_20261216.txt). The [shuffle adoption experiment](profiling/experiments_shuffle50_adoption.md) records the predictions and decision rule.

### By volume (Spark)

| Scale | Full rebuild | One month (Feb 2026) | Peak MiB (full) | Note |
|---:|---:|---:|---:|---|
| 0.5 | 637 s (10.6 min) | not run | 5,829 | |
| 1.0, final pipeline | 1,083 s warm median (18.1 min) | 161 s warm median (2.7 min) | 6,061 | Full rebuild on 18 Dec, February on 16 Dec |
| 2.0 | 1,674 s (27.9 min) | 191, 202, 204 s (median 202, 3.4 min) | 6,017 | order lines by month |
| 3.0, tripled copy | **2,920 s (48.7 min)**, one cold run | **269, 278, 272 s (median 272, 4.5 min)**; 321, 312, 316 s when every step is run | 6,065 (month runs 5,806 to 6,140) | final pipeline (gate, 50 shuffle partitions); copy made by `make_tripled_copy.py`; 14,106 MB spilled (229 MB in the 16 Dec 1.0× adoption run) |

The 0.5× and 2.0× runs used the earlier monthly layout. At 3.0×, both workloads completed but missed their targets. The measured full rebuild was 25% slower than the original prediction. Higher spill is consistent with memory pressure, and the effect was not isolated. The [triple-volume experiment](profiling/experiments_triple_volume.md) records the original 16 Dec baseline, predictions, and measurements. [ADR-001](decisions/ADR-001-spark-on-one-machine.md#the-flip-points) discusses how the later rebuild timing changes the rough growth estimate.

### Single-machine alternatives (the report only; they write no curated tables)

| Engine, machine | Scale | Result | Time |
|---|---:|---|---:|
| Pandas, 2 CPU / 2 GB | 0.02 (dev) | largest tested scale that completes, peak 1,467 MiB by container counter | 51 s |
| Pandas, 2 CPU / 2 GB | 0.03 to 0.5, and 1.0 | killed, exit 137. At 0.03 the container hit 2,048 MiB and recorded one OOM kill. The full history reached 1,893 MiB in samples before the kill | 39 to 52 s |
| DuckDB, 2 CPU / 2 GB | 0.5 | completes | 188, 192 s |
| DuckDB, 2 CPU / 2 GB | 1.0 | completes, same answers as Spark | 407, 412 s |
| DuckDB, 2 CPU / 2 GB | 2.0 | stops at its own 1,500 MB memory cap | 42 s, 232 s |
| DuckDB, 4 CPU / 6 GB | 1.0 and 2.0 | completes, same answers as Spark | 252 s, 409 s |
| DuckDB, 4 CPU / 6 GB | 3.0 | completes, same answers as Spark | 1,159 s |

The [full-history Pandas run](profiling/results/baseline_history_20261214T182756Z.summary.txt) was killed after 39 s. The [smallest failing scale](profiling/results/baseline_scale-0.03_20261214T183737Z.summary.txt) records the container OOM count. Peak memory sampled on the full history can miss the last spike.

Spark produced the full-history promotion report over the already curated tables in **163 s**, peaking at **3,894 MiB**. Its UI records 44 completed stages, 22 MiB of shuffle written and zero disk spill. See the [timing](profiling/results/run_promo-perf-run1_20261215T071628Z.summary.txt) and [stage report](profiling/results/stages_local-1797318998927.md). Pandas and DuckDB read the raw exports. The 163 s Spark report phase starts from curated data, with the rebuild measured separately. At 3.0×, DuckDB took 1,159 s from the tripled raw exports and peaked at 5,870 MiB. The Spark report phase took 356 s over the tripled curated tables and peaked at 5,192 MiB. The comparison matched 74 promotions across 17 columns. [DuckDB timing](profiling/results/single_duck-labbox-scale-3x-copy-run1_20261218T152451Z.summary.txt), [Spark timing](profiling/results/run_triple-promo-perf-run1_20261218T154412Z.summary.txt), and [output comparison](profiling/results/compare_single_machine_scale-3x-copy.txt). [ADR-001](decisions/ADR-001-spark-on-one-machine.md) gives the comparison and volume limits.

## Before / after

### The pipeline as a whole (first version to tuned, order lines by month)

| Measure | Before | After | Change |
|---|---:|---:|---:|
| Full rebuild, cold | 1,400 s | 991 s | -29% |
| One month, all-run median | 197 s with the separate corrections step | 144 s for events, order lines, and checks | -27% across the two versions |
| Shuffle written, full rebuild | 21,434 MB | 12,613 MB | -41% |
| Spilled to disk, full rebuild | 2,928 MB | 456 MB | -84% |

### Events and checks

The events-only job fell from 755 s to 578 s with the adopted narrow rejection pass. Passing a file list helped in some paired runs but slowed the original version on its own. Snappy cut events-only wall time by 2.6% in its comparison and produced 38% larger event files. The standalone checks fell from 429 s to 394 s, with disk spill falling from 2,120 MB to zero. The [tuning ADR](decisions/ADR-004-uneven-work-and-tuning.md) and [generated run summary](profiling/results/run_summaries.md) record the settings, controls, and rejected options.

### Spark UI evidence

Both benchmark tables link to a stage report for every run. Each report comes from the Spark History Server API and includes the slowest stages, task counts, shuffle, disk spill, and task-time skew. The full rebuilds each completed 153 stages and spilled 229 to 264 MiB to disk. The February runs each completed 99 stages and recorded zero disk spill. The stage exports label binary megabytes as MB.

| Spark UI capture | What to look for |
|---|---|
| [History Server overview](profiling/results/spark-ui/History.png) | The first four rows are the 18 Dec full rebuilds, newest first. The UI rounds Spark application duration. The benchmark tables use host wall time. |
| [Before-tuning Stages](profiling/results/spark-ui/before-tuning-local-1797321005526-stages.png) | The 15 Dec baseline shows 137 completed stages with task counts and shuffle columns. |
| [Warm 3 Stage 30](profiling/results/spark-ui/warm-rebuild-local-1797596056850-stage-30-skew.png) | 303 tasks, 7.3 GiB shuffle write, and the rounded duration summary: 0.3 s median and 46 s maximum. |
| [Warm 3 Stage 169](profiling/results/spark-ui/warm-rebuild-local-1797596056850-stage-169-spill.png) | 228.6 MiB of disk spill, shown separately from memory spill. |

To open the original UI from the repository root:

```powershell
docker compose --profile history up -d spark-history
```

Open [Spark History Server](http://localhost:18080), select the application ID from the timing summary, and open **Stages**. Select a stage to inspect its task durations, shuffle, and spill. Application IDs are recorded in each linked timing file.

Earlier runs used for the before-and-after comparison:

| Run | Application | Shuffle | Spill | The scan stage that reads the raw files: median task, slowest task, skew |
|---|---|---:|---:|---|
| first version, full rebuild (1,400 s) | `local-1797321005526` | 21,434 MB | 2,928 MB | 0.56 s, 40.3 s, 72×  |
| tuned, order lines by month | `local-1797329433576` | 12,613 MB | 456 MB | 0.31 s, 25.0 s, 81× |
| final layout before the publish gate | `local-1797360395845` | 12,645 MB | 462 MB | 0.32 s, 27.4 s, 86× |

In the earlier tuned rebuild, the largest legacy files explain the uneven scan tasks. The slowest task used about 18% of the 141 s stage, with 30 heavy tasks for 4 cores. ADR-004 argues not to split the files; with many more cores than heavy files the 25 s task would bound the stage **[Inference, not tested]**.

### Adaptive query execution and shuffle partitions

In two interleaved one-month blocks, 50 shuffle partitions with AQE enabled had a median of 165.5 s against 186 s for 200 partitions. The AQE-off result was within the spread of the controls. At 800 partitions, sampled memory peaked about 0.8 GB higher. The [AQE experiment](profiling/experiments_aqe_shuffle.md) records each run and the hypotheses. The later [adoption experiment](profiling/experiments_shuffle50_adoption.md) tested the full rebuild as well as February before adopting 50.

### Session-to-session variability

The 16 Dec pre-adoption month series included 226 to 410 s after Docker Desktop and WSL restarted. Earlier repeats showed no clear timing benefit from compacting the bookkeeping tables or removing the price check. Task counts and per-megabyte throughput varied between sessions, and the cause was not isolated. See the [generated timing history](profiling/results/run_summaries.md), [task totals](profiling/results/task_totals_20261216.txt), and [interrupted-run note](profiling/results/NOTE_aqe_shuffle_series_interrupted.txt).

### Layout change: order lines by month to by day

| Measure | By month | By day | Change |
|---|---:|---:|---|
| Full rebuild, cold | 991 s | 1,043 s | +52 s (+5%) |
| One month | 144, 144, 148 s | 152, 155, 155 s | +8 to +11 s (+7%) |
| Order-line files | 24 | 728 (average 137 KB, median 129 KB) | 30× the files |
| Lines opened to read the last 7 days | 256,672 to find 56,603 (22% useful) | 56,603 (100%) | exact |
| Lines opened for the last 90 days | 774,684 to find 759,730 (98%) | 759,730 (100%) | exact |
| Day-and-category query, last 7 days, warm median (min to max) | 0.33 s (0.28 to 0.45) | 0.27 s (0.23 to 0.47) | within the noise |
| Same query, last 30 days | 0.39 s | 0.55 s | slower |
| Same query, last 90 days | 0.90 s | 1.23 s | slower |

The 52 s wall-clock increase compares two cold runs. The layout change and additional checks were made together, so this comparison cannot assign the increase to either change. The first query row of `window_query_timing_history.txt` ("cold" 3.00 s) is the first query of the session and includes start-up, so it is not a layout effect and is not quoted.

### File-layout experiments

Daily order-line partitions raised the file count from 24 to 728. The [layout ADR](decisions/ADR-002-table-layout.md) and [category experiment](profiling/experiments_category_layout.md) link the file-count, runtime, and compaction measurements. For the 90-day query grouped by day and category, the measured [file bytes](profiling/results/layout_filebytes_history_20261216.txt) and warm medians were:

| Layout | Files opened | MiB in opened files | Warm median |
|---|---:|---:|---:|
| Month | 3 | 14.49 | 0.69 s |
| Day | 90 | 14.50 | 0.68 s |
| Day and category | 360 | 17.54 | 1.36 s |

For the 7-day window, files opened contained 4.83 MiB on the monthly layout and 1.08 MiB on the daily layout. These are bytes in the matching data files, measured from Iceberg metadata. Physical bytes read by Spark can differ with column and row-group pruning.

## Iceberg operations evidence

- [Finance corrections and time travel](decisions/ADR-003-duplicates-reexports-corrections.md#what-this-survives) documents the before and after tags and the change in promotion revenue.
- [Existing-table layout change](profiling/results/midlab_history_run1.txt) records the schema and partition changes and the file rewrites limited to the hot window.
- [Compaction](profiling/results/maintain_bookkeeping_tables_history_20261216.txt) reduced the run ledger from 536 files to 4 and reconciliation from 204 files to 1. [Orphan cleanup](postmortems/evidence/drill_05A-1_orphans_applied.txt) removed the three files left by the killed write.
- [Expiry evidence](profiling/results/verify_submission_expiry_20261218.txt) records an actual expiry on a disposable Iceberg table. It removed the obsolete snapshot, retained the tagged version, and preserved the current result. Reproduce with the [verification script](profiling/verify_submission_evidence.py). The [first attempt](profiling/results/verify_submission_evidence_20261218.txt) reached the whole-second retention cutoff before a snapshot was eligible, so the successful rerun allowed the scratch snapshots to age past it.

## Caveats

- **Machine and memory.** The 18 Dec rebuild used up to 6,061 of 6,144 MiB in sampled memory, and one 3.0× month run reached 6,140 MiB. Samples can miss short peaks. The targets were met in the headline series on this machine, and the slower month sessions show why the figures are sensitive to run conditions.
- **Volume comparisons.** Scale 0.5× and 2.0× were measured on the earlier monthly layout. Scale 3.0× used a synthetic copy and one full rebuild. There are no warm rebuild timings at 3.0×.
- **Profiling limits.** Compression read time and post-layout compaction on the history were not timed. Layout scan comparisons use rows or files opened from metadata because Spark scan-byte counters were inconsistent.
- **Console observations.** Results without saved run files are documented in the [mid-lab console note](profiling/results/NOTE_midlab_dev_console_observations.txt) and [single-machine note](profiling/results/NOTE_single_machine_prefix_runs.txt).
