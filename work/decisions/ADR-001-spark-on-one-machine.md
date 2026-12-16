# ADR-001: Run the history on Spark in local mode on the existing machine; do not build a cluster

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zaydan

## Context

Kloud Kart's analyst runs a Pandas script that is killed on the full history. Nana was told two things: that she needs a cluster, and that a bigger laptop would do. The brief asks whether the job needs distributed processing at today's volume and at three times it, and what the cheaper alternative is.

- **Today's volume, measured:** 107,923,388 clickstream events and 5,310,290 order lines over two years; 4,791 orders a day in the latest quarter (`profile_history.txt`). The lab brief text quotes about 4,000 a day.
- **Targets (brief):** a full rebuild in under 20 minutes and one month reprocessed in under 3, on the lab machine.
- **Machines (fixed by the brief, limits not raised for any figure below):** Spark container 4 CPUs and 6 GB; "laptop" container 2 CPUs and 2 GB, no swap. There is no cloud budget.
- **Three times today's volume cannot be generated:** the supplied generator refuses `--scale` above 2.0 (`generate_history.py`, line 847). I predicted the 3.0 figures from the 1.0 and 2.0 runs, wrote the predictions down, and then measured 3.0 on a tripled copy of the history (`work/profiling/make_tripled_copy.py`; `work/profiling/experiments_triple_volume.md`). The copy is not the generator's own output; see that file for what it does and does not show.

## Decision

Build and run the pipeline on Spark in local mode, with Iceberg tables, on the existing 4 CPU / 6 GB machine. Do not build or rent a cluster, and do not rely on Pandas for the history.

## Alternatives considered

### Alternative A: Pandas as written, on the 2 CPU / 2 GB laptop

- **How it would work:** the analyst's script (`analyst_promo_report.py`), unchanged.
- **Why it is attractive:** nothing new to learn or run.
- **Why rejected (measured):** it completes only the development copy (scale 0.02: 51 s, peak 1,467 MiB). At scale 0.03 and every larger scale it is killed, exit code 137 (the kernel recorded one memory kill on each of the 0.03, 0.04, 0.06 and 0.08 runs, where that counter was read); at scale 1.0 it dies after 39 s. The largest scale that survives is therefore between 0.02 and 0.03.

### Alternative B: a bigger laptop (Pandas with more memory)

- **How it would work:** the same script on a machine with enough RAM.
- **Why it is attractive:** it is the cheapest change and the second opinion Nana was given.
- **Why rejected (inferred, not run: figures with raised limits do not count):** if memory grew in proportion to data, scale 1.0 would need 50 times the 0.02 peak: about 58 GiB (from the 1,192 MiB docker-stats sample) to about 72 GiB (from the 1,467 MiB container counter, which includes reclaimable file cache). Three times today's volume would need three times that. Both are well beyond an ordinary laptop. The proportional-growth assumption is untested.

### Alternative C: DuckDB, one process, no cluster

- **How it would work:** the same promotion report computed straight from the raw files with the same cleaning rules and settings (`work/single_machine/promo_report_duckdb.py`); output checked against the Spark table: all 74 promotions, 17 columns each, identical on the development copy, at 0.5, on the full history and at 2.0 (`compare_single_machine_*.txt`, each saved from the run that wrote the output file; the DuckDB step that excludes dark-day comparison windows had a bug in the first runs, fixed and re-checked, see `NOTE_single_machine_prefix_runs.txt`).
- **Why it is attractive:** it is the strongest single-machine design that was tried, and it is fast.
- **Why rejected:** see the numbers below. It does the report but not the rest of the job: it writes no curated tables, rejects list, reconciliation or time-travel history, and it was not tested as a writer of those tables. On the 2 CPU / 2 GB machine it fails between 1.0 and 2.0.

### Alternative D: a multi-machine cluster

- **How it would work:** Spark on several machines.
- **Why it is attractive:** it is the answer to data that does not fit one machine.
- **Why rejected (not run, no cloud budget):** every measurement here fits one machine, including twice today's volume. The Spark runs kept most of the four cores busy (mean CPU about 368% of 400%), which suggests **[inference]** they are CPU-bound, so a second machine would add cores, but also network shuffles and operating cost. The tuned full rebuild writes 12.6 GB of shuffle data; over a network that cost would be new. Not tested.

## The numbers

Seconds, with minutes in brackets, from `work/profiling/results/run_summaries.md` (generated from the stored run summaries). Peak memory is docker-stats sampling, a floor.

| Engine, machine | Data size | Result | Time | Peak MiB |
|---|---|---|---|---:|
| Pandas, 2 CPU / 2 GB | scale 0.02 | completes | 51 s | 1,467 (container counter) |
| Pandas, 2 CPU / 2 GB | scale 0.03 to 0.5, and 1.0 | killed, exit 137 | 39 to 52 s | 1,529 to 2,048 (limit 2,048) |
| DuckDB, 2 CPU / 2 GB | 0.5 | completes, same answers as Spark (second run, after the fix) | 188 and 192 (3.1, 3.2 min) | 2,000, 1,806 |
| DuckDB, 2 CPU / 2 GB | 1.0 | completes; same answers as Spark (the 412 s run was compared in the console, the lab-machine run below from the saved file) | 407 and 412 (6.8, 6.9) | 1,862, 1,867 |
| DuckDB, 2 CPU / 2 GB | 2.0 | stops with DuckDB's own out-of-memory error at its self-set 1,500 MB cap (also with the id search split in four); the kernel recorded no kill | 42 and 232 | 1,637, 1,859 |
| DuckDB, 4 CPU / 6 GB | 1.0 | completes, same answers as Spark | 252 (4.2) | 5,801 |
| DuckDB, 4 CPU / 6 GB | 2.0 | completes, same answers as Spark | 409 (6.8) | 5,951 |
| Spark, 4 CPU / 6 GB, full rebuild with checks | 0.5 | completes, checks pass | 637 (10.6) | 5,829 |
| Spark, 4 CPU / 6 GB, full rebuild with checks | 1.0 | completes, checks pass | cold 991, warm 1,004 / 1,025 / 953 (16.5 cold, 16.7 warm median) | 6,143 |
| Spark, 4 CPU / 6 GB, full rebuild with checks | 2.0 | completes, checks pass | 1,674 (27.9) | 6,017 |
| Spark, 4 CPU / 6 GB, one month (Feb 2026) | 1.0 | completes, row counts identical every run | 144, 144, 148 (2.4) | 4,169 |
| Spark, 4 CPU / 6 GB, one month (Feb 2026) | 2.0 | completes, row counts identical every run | 191, 202, 204 (3.4 median) | 5,744 |
| Spark, 4 CPU / 6 GB, full rebuild with checks, **final layout** (order lines by day, correction reason, two more checks), 15 Dec | 1.0 | completes, checks pass, output identical to the earlier build on all 48 months | 1,043 (17.4), one cold run | 5,938 |
| Spark, 4 CPU / 6 GB, one month (Feb 2026), **final layout**, 15 Dec | 1.0 | completes, row counts identical every run | 152, 155, 155 (2.6) | 5,293 |
| Spark, 4 CPU / 6 GB, full rebuild with checks, final pipeline with the price check, before the gate, 16 Dec | 1.0 | completes, checks pass, price check finds 0 lines above list | 1,043 (17.4), one cold run | 6,089 |
| Spark, 4 CPU / 6 GB, one month (Feb 2026), final pipeline with the price check, before the gate, 16 Dec | 1.0 | completes, row counts identical every run | 177 cold, 183, 177 warm; median 177 (3.0) | 5,230 |
| Spark, 4 CPU / 6 GB, full rebuild with checks, **final pipeline: order-lines gate and 50 shuffle partitions (headline)**, 16 Dec | 1.0 | completes, checks pass, gate passes (0 problems), output identical (fingerprint of 48 table-months) | 991 (16.5), one cold run | 5,940 |
| Spark, 4 CPU / 6 GB, one month (Feb 2026), **final pipeline: gate and 50 shuffle partitions (headline)**, 16 Dec | 1.0 | completes, row counts identical every run | 162 cold, 164, 158 warm; median 162 (2.7) | 4,403 |

The rows measured before the mid-lab change (order lines by month, no correction reason) are the 0.5, 1.0 (991 s and 144 s) and 2.0 rows. The 991 s in the old 1.0 row and the 991 s of the final pipeline below are two different runs that happen to share a number; the final-pipeline rows are the figures to read for today's volume. The same day, before the gate and the 50-partition setting, the month ran 176, 176, 184 (before the price check), 177, 183, 177, 190, 183, 176 and, after a Docker restart, 410, 234, 226 s; with the gate and 200 partitions 186, 181, 177 s (see `runtime_report.md`, "Session-to-session variability"). The machine's pace varied by more than the margin on the 3-minute target in some sessions. The 2.0 runs were not repeated on the final layout.
Read the Spark and DuckDB rows with care: they do not do the same work. The DuckDB runs produce the report only. The Spark rebuild also writes the curated tables and rejects, and runs the reconciliation checks (a standalone checks run takes 394 s). Spark's report over the curated tables takes a further 163 s at 1.0.

## The flip points

Volumes are multiples of today's (scale 1.0). Straight-line readings between the measured 1.0 and 2.0 points are inferences, not measurements.

| What | Flips at | Basis |
|---|---|---|
| Pandas on 2 CPU / 2 GB | between 0.02 and 0.03 | measured |
| DuckDB on 2 CPU / 2 GB | between 1.0 and 2.0 | measured |
| Spark full rebuild stays under 20 minutes | about 1.2× to 1.3× | inferred: base 991 s (final pipeline, 16 Dec) plus +670 s per extra 1.0 (slope from the earlier runs at 1.0 and 2.0, which mixes two layouts and the old shuffle setting) gives 1.3×; plus +965 s per extra 1.0 (slope to the measured 3.0 point) gives 1.2×. Rough figures: the cost per extra volume rises as memory runs out |
| Spark one-month reprocess stays under 3 minutes | about 1.3× | inferred: base 162 s (final pipeline, 16 Dec median) plus +58 s per extra 1.0 (slope from the 1.0 and 2.0 runs; the measured 3.0 point gives +55 s, so both agree at 1.3×) |
| Spark full rebuild at 3.0 | **2,920 s (48.7 minutes)**, exit 0, all checks passed | measured on a tripled copy, one cold run (predicted 2,330 s: missed by 25%) |
| Spark one-month reprocess at 3.0 | **272 s median (269, 278, 272; 4.5 minutes)**, all checks passed | measured on a tripled copy, same steps as the 1.0 series (predicted 280 s: held) |
| Spark memory on the 6 GB machine | completes at 3.0 with almost no headroom: peak 6,065 of 6,144 MiB (sampled); 14,106 MB spilled to disk against 229 MB at 1.0 | measured on a tripled copy; beyond 3.0 not tested |

## Consequences

- **What this buys:** one set of curated, reconciled, queryable tables that the analysts read; time travel for Finance's corrections; no new hardware; a month can be reprocessed in about 2.7 minutes today (median of three runs, final pipeline, 16 Dec; 2.6 minutes on 15 Dec before the gate). The same machine copes with twice the volume (measured before the mid-lab layout change).
- **What this costs:** the honest comparison is not flattering. DuckDB produced the same report on the same machine in 4.2 minutes at today's volume against a 16.5-minute Spark rebuild (final pipeline, 16 Dec), though it did less. Spark is more to learn and to operate than a script, and is slower on small data. The full rebuild breaks the 20-minute target at about 1.3× today's volume, and the month breaks 3 minutes at about 1.3×. The margins today are 17% (full rebuild) and 10% (month median), and one slow session of the day (after a Docker restart) ran the month at 226 to 410 s, so they are not guarantees.
- **What it costs the client if I am wrong:** if Spark is more than needed, the client carries a skills and upkeep cost for a job one process could compute. If volume triples, a full rebuild takes about 49 minutes (2,920 s) and a one-month reprocess about 4.5 minutes (272 s median), both measured on a tripled copy: correct, but over both targets. The full rebuild only matters for recovery. Memory is nearly full at 3× (6,065 of 6,144 MiB, 14.1 GB spilled), so **[Inference]** a further increase would need more RAM: one bigger machine, not a cluster.
- **What would make me revisit this:** a month reprocess that must finish in under 3 minutes at more than about 1.3× today's volume; any run killed for memory on the 6 GB machine; a need for results much fresher than a batch rebuild gives (a live feed is a different workload, not covered here) that one machine cannot meet; a decision to give up Iceberg tables, which removes the reason to keep Spark.

## What this survives

- Twice today's volume on the same machine, with all reconciliation checks passing (measured before the mid-lab layout change; not repeated on the final layout).
- Re-running a month: identical row counts on every run at 1.0 and 2.0 (measured).
- It does not survive, without more work, a full rebuild inside 20 minutes beyond about 1.3× today's volume, or any use of the 2 GB laptop.
- **At 3× today's volume** (measured on a tripled copy): it completes with every check passing, in 48.7 minutes for a rebuild and 4.5 for a month. It misses both targets; memory is the limit (6,065 of 6,144 MiB on the rebuild, 14.1 GB spilled; one month run reached 6,140).
- **Next obvious requirement:** a live feed of shopper events, where freshness is measured in seconds, not hours. That needs a job that runs all the time and is separate work from this batch pipeline (Lab 5B takes it up with its own feed and its own database); this decision does not test that workload.
- **Action if a flip point is reached** (owner: Zaydan, or whoever then runs the pipeline; effort **[Assumption]** about 2 days to move to one larger machine and re-measure both targets). Fallback order: first re-time on the client's own machine, then move to the larger machine, a cluster last.
