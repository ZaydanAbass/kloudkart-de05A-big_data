# Runtime report: full rebuild and one-month reprocess

All figures are from stored run files in `work/profiling/results/`; the generated summary of every run is `run_summaries.md` there (`work/profiling/summarise_runs.py` builds it from the run summaries, nothing is typed by hand).

## Target

From the lab brief, on the lab machine with the container limits unchanged (a figure measured with raised limits does not count):

- **Full rebuild of the curated history in under 20 minutes (1,200 s).**
- **One month reprocessed in under 3 minutes (180 s).**
- Both at today's volume (scale 1.0: 107.9 M events and 5.3 M order lines over two years). The brief also asks whether the job needs distributed processing at three times that volume; the supplied generator refuses `--scale` above 2.0, so I predicted 3.0 from the 1.0 and 2.0 runs, wrote the predictions down, and then measured it on a tripled copy of the history (`profiling/experiments_triple_volume.md`).

## Method

- **Hardware and software.** Spark container 4 CPUs and 6 GB, no swap (`docker-compose.yml`, unchanged); Spark 4.1.2 in local mode, Iceberg 1.11.0, catalog `lake`. The Pandas baseline runs in the 2 CPU / 2 GB container with no swap. The Learning Path names Spark 4.1.3; the image has 4.1.2 (to flag to the instructor).
- **What was timed.** Wall-clock seconds of one `spark-submit` from process start to exit, taken by `work/profiling/measure_spark.sh`, which also samples `docker stats` every second (CPU and memory). Full rebuild = `build_curated.py --dataset history` (dimensions, events, order lines, corrections, reconciliation checks). One month = `build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks`. Each run starts a fresh Spark JVM.
- **Cold and warm.** The first run of a series is called cold, the later ones warm. I did not empty the operating system's or Docker's file cache between runs, so "cold" means "first", not "cache empty". The lab asks for "the median of several warm runs plus one cold run", so the figure compared with the target is the **median of the series** (all three month runs); the cold run and the worst run are shown beside it so that nothing is hidden. The full rebuild takes about 17 minutes, so it was run once per series (a cold run); there are no warm repeats of it.
- **p95.** With three or four runs a 95th percentile has no meaning; the table gives the median and the worst run instead.
- **Nothing else running.** One timed job at a time, because two Spark jobs share the four cores and distort each other. The history server (idle) was up, except during the AQE and shuffle block, where it was stopped.
- **Reproduce.**
  ```
  work/profiling/measure_spark.sh <label> build_curated.py --dataset history
  work/profiling/measure_spark.sh <label> build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks
  python work/profiling/summarise_runs.py          # rebuilds run_summaries.md
  python work/profiling/stage_report.py <application id>   # Spark UI evidence, from the history server
  ```
  Each run leaves `run_<label>_<time>.{summary,stdout,samples}` in `work/profiling/results/`; the summary holds the Spark application id that finds the run in the history server.

## Results

Spark, full history (scale 1.0), 4 CPU / 6 GB. Seconds, minutes in brackets.

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---:|---:|---|---:|---|
| Full rebuild, first version, before tuning | 1 | 1,400 (23.3) | n/a | 1,400 (23.3) | **No** (target 1,200) |
| Full rebuild, tuned, order lines by month | 4 (991 cold; 1,004, 1,025, 953 warm) | 998 (16.6) | n/a | 1,025 (17.1) | **Yes** |
| Full rebuild, final pipeline as of 15 Dec (order lines by day, reason column, two new checks) | 1 (cold) | 1,043 (17.4) | n/a | 1,043 (17.4) | **Yes**, by 157 s (13%); one run only |
| One month (Feb 2026), first version | 3 (197 cold; 189, 203 warm) | 197 (3.3) | n/a | 203 (3.4) | **No** (target 180) |
| One month, tuned, order lines by month | 3 (144, 144, 148) | 144 (2.4) | n/a | 148 (2.5) | **Yes** |
| One month, final pipeline, 15 Dec (before the price check) | 3 (152, 155, 155) | 155 (2.6) | n/a | 155 (2.6) | **Yes**, by 25 s (14%) |
| Full rebuild, final pipeline with the price check, no gate, 200 shuffle partitions, 16 Dec | 1 (cold) | 1,043 (17.4) | n/a | 1,043 (17.4) | **Yes**, by 157 s (13%); one run, peak 6,089 MiB |
| One month, final pipeline with the price check, no gate, 200 shuffle partitions, 16 Dec | 3 (177 cold; 183, 177 warm) | 177 (3.0) | n/a | 183 (3.1) | **Yes** by median, by 3 s; the worst run is 3 s over, and the two warm runs average exactly 180 s |
| Full rebuild, with the check-before-publish gate, 200 shuffle partitions, 16 Dec (series v8) | 1 (cold) | 1,135 (18.9) | n/a | 1,135 (18.9) | **Yes**, by 65 s (5%); one run, peak 5,969 MiB |
| One month, with the gate, 200 shuffle partitions, 16 Dec (series v8) | 3 (186 cold; 181, 177 warm) | 181 (3.0) | n/a | 186 (3.1) | **No** (target 180), by 1 s on the median |
| **Full rebuild, final pipeline: gate and 50 shuffle partitions, 16 Dec (series v9, the headline)** | 1 (cold) | 991 (16.5) | n/a | 991 (16.5) | **Yes**, by 209 s (17%); one run, peak 5,940 MiB, spill 229 MB |
| **One month, final pipeline: gate and 50 shuffle partitions, 16 Dec (series v9, the headline)** | 3 (162 cold; 164, 158 warm) | 162 (2.7) | n/a | 164 (2.7) | **Yes**, by 18 s (10%) on the median; the worst run is 16 s under |
| Later repeats, same code without the gate or the setting, 16 Dec: before the price check (176, 176, 184); after compacting two bookkeeping tables (190, 183, 176); after restarting Docker Desktop and WSL (410, 234, 226) | 3 each | 176; 183; 234 | n/a | 184; 190; 410 | Median **yes**; **no** (by 3 s); **no** (by 54 s) |
| Experiment controls, 16 Dec (the control runs of the experiments below, on AC power) | 4 (185, 182, 187, 196) | 186 (3.1) | n/a | 196 (3.3) | **No** (target 180), by 6 s on the median, 16 s on the worst |

Row counts were identical on every month run (4,419,701 events and 209,168 order lines) and every reconciliation check passed on every run. **Both targets are met at today's volume by the pipeline as submitted (the gate in place, 50 shuffle partitions, series v9, 16 Dec): the full rebuild in 991 s and the one-month reprocess with a median of 162 s (158, 162, 164 s).** The output is unchanged: the fingerprint of all 48 table-months before and after the series is identical. How the submitted code got here, in order: without the gate the month was 177 s median (v5); adding the gate left it at 181 s median, 1 s over the target, with a full rebuild of 1,135 s (v8; the gate itself cost about 21 s in the full rebuild's order-lines step and nothing visible in the month); adopting 50 shuffle partitions (hypotheses written first, `experiments_shuffle50_adoption.md`) brought them to 991 s and 162 s (v9). Earlier repeats and the series before the setting change stay in the table. The wall time includes about 15 s of process start-up that the job's own "done in" figure (975 s and 143 to 148 s) leaves out. The month margin is 10%, which is larger than the run-to-run spread seen on the same code (176 to 183 s) but smaller than the one slow session of that day (226 to 410 s after a Docker restart): "met on a measured series", not a guarantee on this machine. The full rebuild was 1,043 s on 15 Dec and again on 16 Dec without the gate (1,115 s on 16 Dec before the price check was added).

Memory is the tight resource. Peak sampled memory of the full rebuild was 6,143 MiB of 6,144 on the tuned run before the layout change, 5,938 on the first final-layout run (15 Dec) and 5,940 on the headline run; the one-month runs peaked at 4,169 and 5,293. Sampling is a floor: a spike between samples is missed.

### By volume (Spark)

| Scale | Full rebuild | One month (Feb 2026) | Peak MiB (full) | Note |
|---:|---:|---:|---:|---|
| 0.5 | 637 s (10.6 min) | not run | 5,829 | |
| 1.0 | 1,004 s warm median (16.7 min) | 144 s median | 6,143 | order lines by month |
| 2.0 | 1,674 s (27.9 min) | 191, 202, 204 s (median 202, 3.4 min) | 6,017 | order lines by month |
| 3.0, tripled copy | **2,920 s (48.7 min)**, one cold run | **269, 278, 272 s (median 272, 4.5 min)**; 321, 312, 316 s when every step is run | 6,065 (month runs 5,806 to 6,140) | final pipeline (gate, 50 shuffle partitions); copy made by `make_tripled_copy.py`; 14,106 MB spilled (229 MB at 1.0) |

The 0.5 and 2.0 runs were made before the mid-lab changes. A straight line between the 1.0 and 2.0 points gave **[Inference]** about +670 s per extra 1.0× for the full rebuild, and so predicted 2,330 s (39 minutes) and 280 s (4.7 minutes) at 3.0× from the final pipeline's base. The measurement on the tripled copy gave 2,920 s (48.7 minutes, 25% above the prediction) and 272 s median (4.5 minutes, inside the predicted band): the cost per extra volume rises as memory runs out (peak 6,065 of 6,144 MiB; 14,106 MB spilled), which a line through two points cannot show. With the measured 3.0 point the flip points for both targets are about 1.2× to 1.3×. The copy is synthetic and the rebuild is one run; see `profiling/experiments_triple_volume.md` for the predictions, what held and what did not. At 2.0× the full rebuild misses 20 minutes and the month misses 3 minutes by 22 s; the brief's targets are for today's volume.

### Single-machine alternatives (the report only; they write no curated tables)

| Engine, machine | Scale | Result | Time |
|---|---:|---|---:|
| Pandas, 2 CPU / 2 GB | 0.02 (dev) | completes | 51 s |
| Pandas, 2 CPU / 2 GB | 0.03 to 0.5, and 1.0 | killed, exit 137 | 39 to 52 s |
| DuckDB, 2 CPU / 2 GB | 0.5 | completes | 188, 192 s |
| DuckDB, 2 CPU / 2 GB | 1.0 | completes, same answers as Spark | 407, 412 s |
| DuckDB, 2 CPU / 2 GB | 2.0 | stops at its own 1,500 MB memory cap | 42 s, 232 s |
| DuckDB, 4 CPU / 6 GB | 1.0 and 2.0 | completes, same answers as Spark | 252 s, 409 s |

DuckDB does less than the Spark rebuild (no curated tables, rejects or checks), so the times are not like for like. ADR-001 carries the argument and the flip points.

## Before / after

### The pipeline as a whole (first version to tuned, order lines by month)

| Measure | Before | After | Change |
|---|---:|---:|---:|
| Full rebuild, cold | 1,400 s | 991 s | -29% |
| One month, median | 197 s | 144 s | -27% |
| Shuffle written, full rebuild | 21,434 MB | 12,613 MB | -41% |
| Spilled to disk, full rebuild | 2,928 MB | 456 MB | -84% |

### Tuning experiments, events step only (`--steps events`, full history)

Each row changes one thing. Wall seconds include everything the job does, including the pass that finds the rows to leave out, which the per-step timers in the run log do not. The switches for x1 to x4 were committed in `tuning.py` before those runs and x5/x6 after them; I did not write the hypotheses down before each run, so the reason given is my reconstruction. Failed and neutral experiments are kept.

| Run | Change (reason) | Wall s | vs first version | Shuffle MB | Adopted? |
|---|---|---:|---:|---:|---|
| x0 | first version (control, run last) | 755 | | 17,735 | |
| x1 | pass the file list so Spark does not list 9,199 files again | 784 | +3.8% | 17,735 | **Worse alone**; helps beside x5 (see x7) but not in the measured set |
| x2 | find duplicates from a narrow projection once | 698 | -7.5% | 8,896 | superseded by x5 |
| x3 | x1 + x2 | 638 | -15.5% | 8,896 | superseded |
| x4 | x3 without Iceberg's redistribution on write (less shuffle) | 664 | -12.1% | 1,454 | **No: far less shuffle, yet slower than x3** (cause not investigated) |
| x5 | one narrow pass finds every row to leave out | 496 | -34.3% | 10,080 | yes (without listing) |
| x6 | x5 + snappy instead of zstd | 483 | -36.0% | 10,080 | **No**: 2.6% faster, events table 2,275 MB against 1,653 MB (+38%) |
| x7 | x5 without listing (control, run last) | 578 | -23.4% | 10,080 | this is the adopted set |
| checks | numeric key, one pass, counts shared | 429 to 394 | -8% | 2,687 to 1,352 (spill 2,120 to 0) | yes |

The listing switch gave no gain alone (+29 s) but saved 60 s beside the narrow passes (x3 against x2) and 82 s in x5 against x7. It is not in the adopted set, so the final timings do not include it. ADR-004 has the argument.

### Spark UI evidence

Stage reports written from the history server (`stage_report.py`) are in `work/profiling/results/stages_<application id>.md`. The three that matter:

| Run | Application | Shuffle | Spill | The scan stage that reads the raw files: median task, slowest task, skew |
|---|---|---:|---:|---|
| first version, full rebuild (1,400 s) | `local-1797321005526` | 21,434 MB | 2,928 MB | 0.56 s, 40.3 s, 72×  |
| tuned, order lines by month | `local-1797329433576` | 12,613 MB | 456 MB | 0.31 s, 25.0 s, 81× |
| final pipeline | `local-1797360395845` | 12,645 MB | 462 MB | 0.32 s, 27.4 s, 86× |

The skew (slowest task about 80 times the median) comes from 30 large legacy files among 9,199 tiny ones. It is the biggest ratio in the run but not the bottleneck: the slowest task is about 18% of that stage's 141 s, with 30 heavy tasks for 4 cores. ADR-004 argues not to split the files; with many more cores than heavy files the 25 s task would bound the stage **[Inference, not tested]**.

### Adaptive query execution and shuffle partitions

**Update, 16 Dec, later in the day: 50 shuffle partitions was adopted** after the gate was added (`work/profiling/experiments_shuffle50_adoption.md`: predictions s1 to s4 written before the runs, results and decision rule after). Full rebuild 1,135 s to 991 s, month median 181 s to 162 s, spill 462 MB to 229 MB, fingerprints identical. The experiment below is the earlier, interleaved evidence that led to the choice.

Hypotheses were committed before the runs (`work/profiling/experiments_aqe_shuffle.md`, which also holds the per-prediction verdicts). One-month reprocess, final pipeline, 16 Dec, on AC power, history server stopped, two interleaved blocks of six runs; every run exited 0 and spilled nothing.

| Setting | Runs (s) | Median s | Against control | Peak MiB (sampled) | Predicted | Held? |
|---|---|---:|---:|---:|---|---|
| Control: AQE on, 200 partitions | 185, 182, 187, 196 | 186 | n/a | 5,085 | n/a | n/a |
| AQE off, 200 | 195, 198 | 196.5 | +10.5 s (+5.6%) | 4,631 | slower, under 15 s | Yes in size; inside the control's own spread, so not proven |
| AQE on, 50 | 167, 164 | 165.5 | **-20.5 s (-11%)** | 4,956 | no difference (within 5 s) | **No** |
| AQE on, 800 | 201, 195 | 198 | +12 s (+6.5%) | 5,861 | no difference, or slightly slower | Yes; memory about 0.8 GB higher, not predicted |
| AQE off, 50 | 178, 170 | 174 | -12 s (-6.5%) | 4,980 | faster than AQE off alone; within 5 s of control | Half: faster than AQE off alone, but not within 5 s of the control |

What this shows, and does not:
- **50 partitions was faster than the control in both blocks**, and both of its runs are below all four control runs. This is the only difference I claim. It contradicts my prediction: in the stage reports several stages still ran 200 tasks with AQE on (for example a `count` stage reading 116 MB), so AQE had not shrunk them as I assumed. With 50 the same stage ran 50 tasks; with 800, 800 tasks. Fewer tasks went with faster, more tasks with slower. That "scheduling overhead of many tiny tasks" is the reason is an **[Inference]** from task counts; it was not isolated.
- AQE off against on (+10.5 s) is as large as the spread between the controls (14 s). I do not claim AQE helps on this job.
- 800 partitions raised peak memory by about 0.8 GB over the highest control sample while staying inside the limit (5,861 of 6,144 MiB). This matters because the pipeline already runs near the memory limit (caveat 3).
- **Not adopted.** These are one-month runs. The full rebuild shuffles 12.6 GB and spills 462 MB; fewer, larger tasks there could spill more. Adopting 50 would need both targets re-measured, and has not been done.
- The first series of this experiment was thrown away: the PC went to sleep for about 11 hours in the middle of one run, and the laptop had been on battery (`work/profiling/results/NOTE_aqe_shuffle_series_interrupted.txt`). `measure_spark.sh` now records the power source in every run summary.

### Session-to-session variability

The control of this experiment is the final pipeline with default settings, the same code as the 15 Dec month runs (152, 155, 155 s). On 16 Dec, on AC power, it took 185, 182, 187 and 196 s. The step timers barely moved (events 32 to 34 s, order lines 18 to 21 to 25 s) and mean CPU use was not lower (324% against 299%), so the extra 30 s is outside the timed steps and I did not find where. The machine is a four-core laptop with other programs open; I did not isolate the cause. What follows from it: the 25 s margin on the 3-minute target is smaller than the difference between two days on this machine, so "met" on 15 Dec is a measured fact, not a guarantee. The recommendation to the client should not rest on that margin.

Later on 16 Dec I repeated the month three times after each of three changes, all on AC power with the history server stopped (`results/run_v4-*`, `run_v5-*`, `run_v6-*`, `run_v7-*`):

| Series (16 Dec) | Month runs (s) | What had changed |
|---|---|---|
| v4 | 176, 176, 184 | the pipeline before the price check was added |
| **v5 (headline)** | **177, 183, 177** | the final pipeline: price check added |
| v6 | 190, 183, 176 | the run diary (536 files) and reconciliation (204 files) tables compacted to 4 and 1 files; three earlier attempts (13:25 to 13:28 UTC) never started the job because Docker was restarting, and are kept apart, with a note, in `results/invalid_attempts/` |
| v7 | 410, 234, 226 | Docker Desktop quit, `wsl --shutdown`, Docker restarted; the first run after a restart was a cold start that also hit the 6,144 MiB limit |
| v8 | 186, 181, 177 | the check-before-publish gate added (`gate.py`); 200 shuffle partitions |
| **v9 (headline)** | **162, 164, 158** | the gate and 50 shuffle partitions |

- **The price check costs no visible time:** v4 (without) and v5 (with) are within noise of each other.
- **The tiny-file hypothesis was tested and did not hold.** I had expected the small bookkeeping tables to slow the month. After compaction the runs were not faster and the task count stayed at 2,382 (v6; `results/task_totals_20261216.txt`).
- **Restarting did not restore the pace; it made it worse for that series.** The cause of the slower pace after 15 Dec is not found. The history-server totals (`results/task_totals_20261216.txt`) show the 15 Dec month runs with 1,822 to 1,825 tasks and the first 16 Dec runs with 2,373 to 2,382 (92 completed stages in both, so the extra tasks sit inside stages that already existed; I did not isolate which); the pace per megabyte read was also 25 to 30% slower. I did not isolate the cause. Host checks after v7 (CPU at its full 2.7 GHz, 6% load, AC power, Balanced plan, 11 GB free) found nothing; the temperature sensors could not be read, so heat throttling is not ruled out.
- **What this means for the claim:** the headline (v9) is a real, complete, reproducible measurement of the final code, taken on the machine at its ordinary pace of that afternoon. The v7 series shows the machine can run 40% to 130% slower after a restart and a cold start, and that would break the 3-minute target even with the margin that 50 partitions gave. The 3-minute target is therefore "met on a measured series, not guaranteed".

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

Of the +51 s of job time between the two full rebuilds, about +19 s sits in the step timers (order lines and corrections, 419.8 s of steps against 438.4 s) and about +33 s outside them; the two new checks are the likely place but I did not isolate it. The first query row of `window_query_timing_history.txt` ("cold" 3.00 s) is the first query of the session and includes start-up, so it is not a layout effect and is not quoted.

### File-layout experiments

- **Partitioning, month against day:** measured above. Day partitioning reads exactly the lines asked for and costs files; at this volume it does not make queries faster. Category was tested on a copy of the history (16 Dec, `profiling/experiments_category_layout.md`, ADR-002 alternatives C and F). Day and category: 2,912 files (121 MB against 97 MB), and the brief's 90-day query 1.36 s against 0.68 s, opening 360 files against 90. Category alone: 4 files of 22 MB; the 90-day query reads all 5,089,479 lines instead of 759,730, not slower in time (0.53 s against 0.65 s) because the table is only 86 MB; the 7-day query is slower (0.31 s against 0.19 s). Day only stays. Sorting by category inside the day files pruned nothing at file level.
- **File count and size, and compaction:** on the history, order lines went from 24 files to 728 (97 MB in all). On the dev copy the routine compaction job turned 173 files into 728 by re-laying-out the remaining monthly files; with day partitions each partition is already one small file, so compaction has little to merge. The events table is 25 monthly files of about 66 MB. I did not run compaction on the history after the change.
- **Compression:** zstd (Iceberg's default) against snappy on the events step: 2.6% faster to write, 38% larger on disk (x6). **Read time was not compared.**
- **Bytes scanned:** not measured. The layout evidence is lines and files opened, read from file metadata (`midlab_history_run1.txt`).

## Caveats

1. **The final full rebuild is one run per series** (1,043, 1,115 and 1,043 s without the gate; 1,135 s with it and 200 partitions; 991 s with it and 50; the 991 s of the older monthly-layout rows is a different run with the same number). Cold and warm repeats exist for the layout before the mid-lab change (four runs) but not after it; the 17% margin of the headline (991 s) rests on a single measurement, as do the earlier 1,043 s (15 Dec) and 1,115 s and 1,043 s (16 Dec). The lab asks for a cold run plus the median of warm runs; the rebuild has the cold run only.
2. **"Cold" means first, not cache-empty.** The file cache was not dropped.
3. **Memory is at the limit.** 6,143 of 6,144 MiB peak (sampled) before the layout change, 5,938 to 5,940 after. Any further data or memory use could kill the run; the sampled peak was 6,017 at 2.0 (older layout) and 6,065 for the 3.0 rebuild, and one 3.0 month run reached 6,140.
4. **The scale 0.5 and 2.0 runs predate the mid-lab changes.** The 3.0 figures are from a tripled copy of the history made by `make_tripled_copy.py` (ids rewritten; customers, products and sessions not multiplied), one cold full rebuild and three month runs; the copy is not the lab generator's output.
5. **The wall time and the step timers differ.** The narrow pass that finds the rows to leave out runs before the events step timer starts, so per-step figures in the run log understate the events work. Wall time is the figure to compare with the target.
6. **Listing was left out of the adopted set**, although it appears to help beside the narrow pass. The final timings do not include it.
7. **The 27 to 29% gain from tuning mixes several changes**; individual contributions beyond the table are not separated.
8. **DuckDB and Spark do different work**, so their times are not like for like.
9. **Tuning checklist items not run:** compression read time; compaction on the history after the layout change. Bytes opened per query were taken from file sizes in the files metadata for the layout comparison; Spark's own scan-byte figure was inconsistent between queries and is not used. Adaptive query execution and shuffle partitions were run (section above) on the one-month job only, with two runs per setting. The hypotheses for the x0 to x7 tuning rows were not all written before the runs; those for the AQE and shuffle experiments were.
10. **Evidence read from the console and not saved as run files** is listed in `NOTE_midlab_dev_console_observations.txt` and `NOTE_single_machine_prefix_runs.txt`.
11. **Machine.** Timings are for this machine and this Docker setup; another machine will give other seconds. The comparison between layouts and versions on the same machine is the claim, not the absolute figure.
12. **The month target is met by median on the headline series (162 s) with a 10% margin, but the machine's pace is not stable.** The experiment controls (182 to 196 s), series v6 (median 183 s) and v7 (median 234 s) and the gated series with 200 partitions (181 s) were over 180 s; they ran the code before the setting change (v8: gate only). The full rebuild was under 1,200 s every time it was run (1,043, 1,115, 1,043, 1,135 and 991 s). See "Session-to-session variability".
13. **The AQE and shuffle comparisons are within one session.** Their seconds are not comparable with the 15 Dec figures, only with each other. **The 50-partition adoption is one series** (one rebuild, three month runs); the gain is measured on this machine on 16 Dec and its cause (less scheduling overhead) is an inference.
