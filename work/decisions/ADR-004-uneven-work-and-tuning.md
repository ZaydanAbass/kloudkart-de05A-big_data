# ADR-004: Make the rebuild faster by moving less data, and leave the uneven raw files as they are

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zaydan
- **Who did the work, and how long:** Zaydan decided and owns this; Claude (an AI assistant) ran measurements and drafted text under Zaydan's direction, and Zaydan adopted it (see Status). Elapsed: 14 to 16 December 2026 for the whole lab (first and last commits); working hours were not logged.

## Context

The first version of the pipeline missed both targets: a full rebuild took 1,400 s (23.3 minutes) against 1,200, and one month took 197 s median against 180. The raw files are very uneven, and that unevenness shows in the Spark UI.

- **The files** (`file_shape_history.txt`): 9,199 platform files with a median of 1,339 rows and 0.03 MB each, and 30 legacy files with a median of 1.55 M rows and 31.9 MB each. One product (10846) is 14.4% of all events.
- **The skew:** the scan stage reading them has a median task of 0.31 s and a slowest task of 25.0 s in the tuned full rebuild (81×). In the first full rebuild the same stage was 0.56 s against 40.3 s (72.2×), and 0.48 s against 39.5 s (81.5×) in the events-only run of the first version (x0 below). The same stage was 137.7× at scale 0.5 and 67.8× at scale 2.0.
- **Where the time was** (first version, events step run alone, stage report `stages_local-1797348310391.md`): the stage that reads and shuffles every column of the events (195 s, 8.3 GB written), the next shuffle stage (155 s, 200 tasks, 7.4 GB written), and the Iceberg write (148 s, 1,937 MB of output). 17.7 GB were shuffled in total.
- **The method** (learning path): one hypothesis, one change, measure again, keep the failures. Experiments are switchable by name (`tuning.py`), so each row below can be repeated with one command.

## Decision

Reduce what is shuffled and scanned: find the rows to leave out once, from a narrow projection (id, type, event time, arrival date, file, row position), cache that small result and use it for both the curated table and the rejects table; make the reconciliation checks use a numeric key. Cut Spark's shuffles into 50 pieces instead of its default 200 (`spark.sql.shuffle.partitions`; adopted last, after the order-lines gate was added; see Alternative D). Keep Iceberg's default write distribution and compression. Do not redistribute or split the 30 large legacy files.

## What was tried

Full history, 4 CPU / 6 GB, events step only (`--steps events`), seconds, from `work/profiling/results/run_summaries.md`. The switches for x1 to x4 were committed in `tuning.py` before those runs; x5 and x6 were run from the working tree and committed afterwards; x0 and x7 are controls run later, after the other rows raised the question. I did not record the hypotheses in writing before each run, so the "hypothesis" column is my reconstruction of the reasoning, not a pre-registered prediction. Wall time is the whole job, including the narrow pass, which the per-step timers in the run log do not cover.

| Run | Hypothesis, and what changed | Wall | vs first version | Shuffle written | Held? |
|---|---|---:|---:|---:|---|
| x0 | first version, all switches off | 755 | | 17,735 MB | |
| x1 | Spark lists the 9,199 files again before reading; passing the list will save that | 784 | +3.8% | 17,735 MB | **no, on its own**: no change in shuffle, 29 s slower (see x3, x5 and x7) |
| x2 | duplicates can be found from a narrow projection, so the wide read need not be shuffled twice | 698 | −7.5% | 8,896 MB | yes |
| x3 | x1 and x2 together | 638 | −15.5% | 8,896 MB | yes beside x2: 60 s faster than x2 alone (698) |
| x4 | writing without Iceberg's redistribution by month avoids a shuffle | 664 | −12.1% | 1,454 MB | **no**: far less shuffle, yet slower than x3 (the reason was not investigated) |
| x5 | one narrow pass can find every row to leave out (id, type, window), so the raw files are not scanned again for the rejects table | 496 | −34.3% | 10,080 MB | yes |
| x6 | snappy writes faster than zstd | 483 | −36.0% | 10,080 MB | wall −2.6% against x5, but the events table is 2,275 MB against 1,653 MB (+38%): **not adopted** |
| x7 | control: the adopted narrow pass without the listing switch (x5 minus listing) | 578 | −23.4% | 10,080 MB | x5 is 82 s faster than x7: listing helps beside the narrow pass |

The reconciliation checks, run alone: 429 s with 2,687 MB shuffled and 2,120 MB spilled to disk (first version); 394 s with 1,352 MB shuffled and no spill with the numeric key, one pass over the curated events and shared id counts. Adopted.

The adopted set (`rejects-once` and `fast-checks`; `shuffle-50` was added later, see below) gave the final timings: full rebuild 991 s cold and 1,004 s warm median (shuffle 12.6 GB, spill 456 MB, against 21.4 GB and 2.9 GB for the first full rebuild, the 1,400 s run), one month 144 s. **A correction to my own first reading:** I left `listing` out of the adopted set because x1 alone showed no gain. The later paired runs say otherwise: 60 s in x3 against x2, 82 s in x5 against x7. The full-rebuild timings in this ADR were all measured with the adopted set *without* listing, so they do not include that gain. The only run-to-run spread I have is for the full rebuild, 72 s (953 to 1,025 s); the events-only runs were each done once. The two paired differences (60 s and 82 s) are about 0.8 and 1.1 times that spread, so they are suggestive, not conclusive. I did not adopt it afterwards, because the final figures at 0.5, 1.0 and 2.0 were taken with the adopted set as it was, and the targets were already met. Why it helps beside the narrow pass but not alone was not investigated.

The timings above were taken with order lines partitioned by month. After the mid-lab change (ADR-002: order lines by day, a correction reason, two more checks) the same adopted set, on 15 Dec, took 1,043 s for the full rebuild (one cold run; shuffle 12.6 GB, spill 462 MB, peak 5,938 MiB) and 152, 155 and 155 s for one month. Those are the figures to read for the pipeline as submitted. The cost of the new layout and checks (about +52 s on the rebuild and +8 to +11 s on the month) was not isolated.

## Alternatives considered

### Alternative A: split the 30 legacy files, or add partitions, before the scan

- **How it would work:** read the large files in smaller pieces so no single task takes 25 seconds.
- **Why it is attractive:** it attacks the thing the UI points at: the 81× gap between the median and the slowest task.
- **Why rejected (reasoned, not run):** there are 30 heavy tasks for 4 cores, so the cores stay busy; the slowest task (25.0 s) is 18% of the stage's wall time (141 s), and it would matter only if it were most of the stage. At 2.0 the stage takes 292 s while the slowest task is 36.1 s (12%): the stage grows with the amount of data, not with the straggler. The stage is the second longest in the run, so at best 141 of 991 seconds (14%) could be saved, and the target was already met with 15% to spare in the slowest run (1,025 s against 1,200). Splitting a file is at most two ways anyway (the legacy files have one or two row groups). **[Inference]** with many more cores than heavy tasks the 25-second task would become the bound; that is not the situation on this machine.

### Alternative B: leave the first version

- **Why it is attractive:** it works, and passes its checks.
- **Why rejected (measured):** 1,400 s for a full rebuild and 197 s for a month, both over the target.

### Alternative C: snappy compression

- **Why it is attractive:** a small speed gain at no code cost.
- **Why rejected (measured):** 2.6% faster overall for a 38% larger events table (2,275 against 1,653 MB). The target did not need it.

### Alternative D: change how many tasks Spark cuts the work into (adaptive execution and shuffle partitions): 50 partitions ADOPTED, adaptive execution off not adopted

- **How it would work:** settings only: switch adaptive query execution off, or set `spark.sql.shuffle.partitions` to 50 or 800 instead of the default 200. Hypotheses and predictions were committed before the runs (`work/profiling/experiments_aqe_shuffle.md`).
- **Why it is attractive:** no code change; the checklist asks for these two settings to be compared.
- **Result (measured, one-month reprocess, final pipeline, two interleaved blocks against a control run in the same session):** 50 partitions was about 11% faster than the control in both blocks, against my prediction of no difference. Adaptive execution off was about 6% slower, no more than the spread between control runs, so I do not claim an effect. 800 partitions was about 6% slower and raised peak memory by about 0.8 GB. The stage reports show why the 50 result is plausible: with 200 partitions several stages still ran 200 small tasks. That fewer tasks cost less overhead is an inference, not isolated.
- **Why it was first held back:** the runs were one month only. The full rebuild shuffles 12.6 GB and spills 462 MB, and fewer, larger tasks there could spill more. Adopting 50 needed both targets measured again.
- **Adopted for 50 partitions, after the gate was added (16 Dec, series v9):** with the order-lines gate in (`improvement.md`, `gate.py`) the month median was 181 s, 1 s over the target, with 200 partitions. I wrote four predictions and a decision rule first (`work/profiling/experiments_shuffle50_adoption.md`), added `shuffle-50` to the adopted set and re-measured both targets. Result: full rebuild 1,135 s to 991 s (-13%), month median 181 s to 162 s (-10%; 158, 162, 164 s), spill 462 MB to 229 MB (not more, as I feared), peak memory 5,940 of 6,144 MiB, all four runs exit 0, the fingerprint of all 48 table-months identical before and after. The prediction that the full rebuild would not gain was wrong. **Why it is faster is still an inference** (fewer small tasks, less scheduling overhead); I did not isolate it.
- **Not adopted:** adaptive execution off (about 6% slower, within the noise) and 800 partitions (about 6% slower, +0.8 GB peak memory).
- **What it costs if wrong:** a setting tuned on this machine and these volumes; at a much larger volume 50 pieces may be too few (the lab's own text: the default is wrong in both directions). The revisit trigger is a stage in the Spark UI whose tasks spill heavily or a run killed for memory.

### Alternative E: write without redistribution

- **Why it is attractive:** it cut the shuffle from 8.9 GB to 1.5 GB.
- **Why rejected (measured):** it was slower (664 s against 638 s). I do not know why; the number of files written was not measured.

## Consequences

- **What this buys:** both targets met (listing, a possible further gain of about 60 to 80 s on the rebuild, is not included). On the final pipeline (gate and 50 shuffle partitions), 16 Dec: 16.5 minutes (991 s) against 20, a 17% margin, and a month median of 2.7 minutes (158, 162, 164 s) against 3, a margin of 10%. Before the setting change, with the gate, they were 1,135 s and 181 s (1 s over). On 15 Dec before the price check the month was 2.6 minutes (152 to 155 s). Earlier series of the month on the same day without the setting were 176 to 190 s and, after a Docker restart, 226 to 410 s, so the month margin is not a guarantee (`runtime_report.md`). On the earlier monthly layout: 15.9 to 17.1 minutes and 2.4; on the earlier monthly layout 15.9 to 17.1 minutes and 2.4. Less spill (456 MB against 2,928 MB in the first full rebuild); the sampled memory peak did not fall with it. Every attempt, including the failed ones, is kept and repeatable (`--exp listing`, `dist-none`, `snappy`).
- **What this costs:** the scan still has an 81× skew and one 25-second task. Memory still peaks at 6,143 MiB of 6,144 on one full run: the margin is nil. On the events-only runs the whole job took 729 s in the first version (x0) and 558 s with the adopted set (x7), about 170 s less. The per-step timers in the run log (501 s and 303 s for the events step) overstate that gain, because the narrow pass runs before the step timer starts.
- **What it costs the client if I am wrong:** if the skew matters more than argued, a full rebuild is slower than it needs to be; it is a recovery path, not the daily one. The one-month run, the daily path, is 144 s on the monthly layout, 152 to 155 s on the final layout (15 Dec) and a median of 162 s on the final pipeline with the gate and 50 shuffle partitions (16 Dec).
- **What would make me revisit this:** a full rebuild that no longer fits the target (inferred at about 1.3× today's volume on the final layout, ADR-001); a machine with many more cores than the 30 heavy tasks; a run killed for memory; a stage in the Spark UI where the slowest task is most of the stage's wall time.

## What this survives

- The same code, unchanged, on 0.5 and on 2.0 times today's data: both complete and pass all checks (637 s and 1,674 s).
- Repeating: on the monthly layout, four full rebuilds in 953 to 1,025 s and three months in 144 to 148 s; on the final layout, one full rebuild in 1,043 s on 15 Dec and again on 16 Dec (with the price check), and three months in 152 to 155 s on 15 Dec and 158, 162, 164 s on 16 Dec with the gate and 50 shuffle partitions (earlier same-day series without them: 176 to 190 s, and 226 to 410 s after a Docker restart).
- It does not survive without further work a doubling of volume inside the 20-minute target (27.9 minutes at 2.0).
- **At 3× today's volume:** the full rebuild peaked at 5,940 MiB of the 6 GB limit at 1.0×, so more spilling is expected; ADR-001 gives the time estimate. Not measured.
- **Next obvious requirement:** a new raw source or a new column shifts which files are the uneven ones; `file_shape.py` shows the shape before anyone tunes.
