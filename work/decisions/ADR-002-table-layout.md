# ADR-002: Keep events by month, move order lines to days in place, and re-lay-out only the last 90 days

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zaydan
- **Who did the work, and how long:** Zaydan decided and owns this; Claude (an AI assistant) ran measurements and drafted text under Zaydan's direction, and Zaydan adopted it (see Status). Elapsed: 14 to 16 December 2026 for the whole lab (first and last commits); working hours were not logged.

## Context

The curated tables were first built with the layout in `tables.py`: events and order lines partitioned by month, rejects by source and month, compression and target file size left at Iceberg's defaults. Part-way through the lab the requirements moved (lab brief, as quoted in the A-to-Z checklist, Phase 4): analysts mostly ask about the last 90 days "by day and by category", and Finance wants every corrected line to say why it was corrected. Both changes "land on the tables you already have, without rebuilding two years of history". The Learning Path (mid-lab chapter) calls the rebuild "the wrong answer… and the tempting one" and says a partial rewrite of the hot 90 days is legitimate if it is argued in an ADR with its cost.

- **The table today:** 5,089,479 order lines; 728 distinct order days; 4 categories (`work/profiling/results/state_history_after_v3_rebuild.txt`). Events: 107,493,310 rows in 25 monthly files of about 66 MB (1,652.5 MB in all).
- **Constraint:** the history was already built and corrected when the change arrived, so the change had to be made on the live table, with the old state still readable.
- **Open:** how Lab 5B will query these tables is not in the 05A material I read **[Open question]**. The layout below is chosen for the 05A question (last 90 days, by day and category), not for a streaming reader.

## Decision

1. **Events stay partitioned by month.** Nothing in the brief asks otherwise, and a month is the unit the one-month reprocess replaces.
2. **Order lines move from months to days** with one metadata operation (`REPLACE PARTITION FIELD months(order_ts) WITH days(order_ts)`). Older files keep their monthly layout; every later write is by day. Partitioning is by day only; category is not a partition field.
3. **`correction_reason` is added as a column in place** (metadata only) and **backfilled for the 1,884 lines Finance has already corrected**, with one merge that sets Finance's own reason text. It stays null on every other line. A check on every run asserts both directions.
4. **The files of the last 90 days are re-laid-out by day** (a bounded rewrite of the 3 monthly files that hold them), counted back from the newest order line, window length a setting (`KK_HOT_WINDOW_DAYS`).
5. Compression and target file size stay at Iceberg's defaults. Before and after, the old state stays readable through the tags `midlab_before` and `midlab_after` (and `finance_corrections_before` / `_after` from the earlier change).

## Alternatives considered

### Alternative A: keep order lines partitioned by month

- **How it would work:** make no layout change; analysts filter on `order_ts` and Iceberg prunes to the months.
- **Why it is attractive:** fewer, larger files (24 instead of 728), and on this volume it is as fast or faster: the warm median of the day-and-category query over the last 90 days is 0.90 s on the monthly layout against 1.23 s on the daily one (`window_query_timing_history.txt`).
- **Why rejected:** the brief asks for the change, and the monthly layout reads a whole month to find a week: for the last 7 days it must open 1 file of 256,672 lines to find 56,603 (22% of what is read). One bad day cannot be replaced without replacing its month. I do not claim the daily layout is faster: for 7 days the warm median is 0.27 s against 0.33 s (inside the noise, 0.23 to 0.47 s), and for 30 and 90 days it is slower.

### Alternative B: rebuild the whole history in the new layout

- **How it would work:** change `tables.py` and run the full rebuild.
- **Why it is attractive:** the table ends fully consistent in one layout, with no mixed state to reason about.
- **Why rejected:** it is the answer the Learning Path warns against, it costs a full rebuild (1,043 s cold on the new layout, as measured on 15 Dec; the submitted pipeline was measured later, see `runtime_report.md`; the machine is unusable for other work meanwhile) and it replaces the table rather than evolving it, which is what the format is for. The metadata change took 0.05 s on the full history and made no snapshot. I did run one full rebuild afterwards, but to re-measure the 20-minute target, not to make the change: it reproduced all 48 monthly fingerprints exactly and, as a side effect, left the table entirely in day files.

### Alternative C: partition by day and category

- **How it would work:** add `category` as a second partition field.
- **Why it is attractive:** it matches the wording "by day and by category".
- **Why rejected (measured on a copy of the history, 16 Dec; `work/profiling/experiments_category_layout.md`):** I read "by day and category" as how analysts group the query (one row per day per category), not as a filter. The brief's own question groups by category without filtering on it, and that is the query that gets worse on this layout: 360 files to open instead of 90, 17.5 MB instead of 14.5 MB, and 1.36 s against 0.68 s (warm median of 4; the fastest repetition on day-and-category, 1.22 s, is slower than the slowest on day-only, 1.07 s). The files go from 728 to 2,912 (average 42 KB) and the table from 97 to 121 MB. It does help a query that filters on one category: for "Phones and Accessories", the biggest category (35% of lines), it reads 6.2 MB and 267,536 lines against 14.5 MB and 759,730, but was not faster (0.46 s against 0.42 s). My earlier assumption that Parquet's column statistics could prune category inside a day file was tested and is **wrong at file level**: every day file holds all four categories, so even with rows sorted by category inside the file, no file could be skipped (same 90 files, 14.5 MB). Whether a row group inside a file could be skipped was not inspected. The rule I wrote before the runs (adopt only if the one-category query reads under half the bytes and the brief's query is not slower) fails on its second half. A plain bulk write into this layout also ran out of the 4 GB driver memory until each task was made to sort its rows (`NOTE_category_layout_first_attempt_failed.txt`).

### Alternative D: change the partitioning only, leave all existing files as they are

- **How it would work:** do only the metadata operations the Learning Path shows; new writes are daily, old data stays monthly forever.
- **Why it is attractive:** no data file is rewritten at all, which is the strict reading of "no rebuild".
- **Why rejected, with doubt:** the common question reads the last 90 days, and those files would stay monthly until the next write touches them. The re-layout of the 3 monthly files in the window cost 9.3 s on the full history and replaced 3 files with 92. For the 7- and 30-day windows it removes the over-read (22% to 100% of lines read useful for 7 days). For the 90-day window the monthly layout was already 98% useful (774,684 lines opened for 759,730 needed), so the rewrite buys almost nothing there, and no wall-time gain was measured. It is a small, cheap choice with little measured benefit; I made it so that every window up to 90 days is read exactly, and it is the first thing to drop if it is judged not worth its files.

### Alternative E: leave `correction_reason` null on rows that were already corrected

- **How it would work:** add the column and fill it only on future corrections (the Learning Path example is "added, not backfilled").
- **Why it is attractive:** no data file is touched; old rows read null, which the Learning Path calls correct for rows that were not corrected.
- **Why rejected:** the 1,884 FS2603A lines already were corrected. Leaving their reason null would show them as corrected-without-reason, which is exactly what Finance asked to end. The cost is one rewritten file: the backfill replaced the March 2026 file (233,853 lines) with 31 daily files and left 23 files untouched (`midlab_history_file_proof_from_tags.txt`). A merge that writes delete files instead of rewriting the file was not tried.

### Alternative F: partition by category only

- **How it would work:** replace the month partitioning with `category` and no time field.
- **Why it is attractive:** the checklist lists "category" as a partitioning to compare; analysts group by category; the table becomes 4 files (22 MB each), which is the fewest files of any layout tried.
- **Why rejected (measured on a copy of the history, 16 Dec; `work/profiling/experiments_category_layout.md`, addendum):** every category has orders on every day, so a time window cannot skip any partition. The brief's 90-day question opens all 4 files and reads 5,089,479 lines, 6.7 times the 759,730 that the day layout reads; a 7-day question reads the same 5,089,479 lines against 56,603 (90 times). At today's volume the whole table is 86 MB, so the 90-day query was **not** slower (0.53 s against 0.65 s, ranges overlapping). The 7-day query was slower (0.31 s against 0.19 s, ranges not overlapping). I had predicted the 90-day query would be slower; that prediction was wrong. The rejection rests on the lines read, which grow with the table, and on the 7-day result; it does not rest on the 90-day timing. That the gap would widen at larger volume is an inference, not measured.

## Consequences

- **What this buys:** the change landed on the live table with the old state intact and checked. Partition change 0.05 s, column add 0.09 s, backfill 7.7 s, re-layout 9.3 s; snapshots 14 before the metadata steps and 14 after; row count and money totals identical (5,089,479 lines, net GHS 6,358,891,762.17); the 90-day result identical (759,730 lines, GHS 923.6 M). The file list before and after the metadata steps is identical (`midlab_history_run1.txt`; the file-level proof is in `midlab_dev_run3_file_proof.txt`, run live on dev, and `midlab_history_file_proof_from_tags.txt`, read from the tags). The old table is readable by time travel to `midlab_before`: 5,089,479 rows without the reason column.
- **What this costs:** many small files. The daily order lines are 728 files of 97 MB in all, an average of 137 KB. The monthly layout had 24. On dev, the routine compaction job turned the remaining monthly files into day files too (173 files to 728): maintenance will finish the move to days by itself. The one-month reprocess is slower on the new layout, 152, 155 and 155 s against 144, 144 and 148 s before, still under 180 s (measured 15 Dec); the full rebuild took 1,043 s cold against 991 s before, still under 1,200 s (15 Dec, one run). The cause of the increase was not isolated: more files and the two new checks are candidates. Bytes scanned were not measured; the evidence is lines and files opened, from file metadata.
- **What it costs the client if I am wrong:** if analysts' queries are mostly a few days, the daily layout is right and the small files cost little; if they are mostly months, the daily layout is slower for no gain (it already is, at 30 and 90 days). A wrong choice costs seconds per query at this volume, not correctness, and it can be reversed by the same metadata operation.
- **What would make me revisit this:** the 90-day query becoming slower than a user will tolerate because of file count; table size growing so that days hold far more data (a straight-line reading puts a day file at about 400 KB at three times today's volume, still small); Lab 5B writing to this table by a different key; analysts mainly asking for one category over a long window (the measured gain is bytes, not time, at this volume), or a much larger volume at which 2,912 small files would be a smaller share of the cost.

## What this survives

- **Mixed layouts:** a one-month reprocess works on a table that holds both layouts. On dev it replaced a month in each of the three states (a month with Finance's corrections, a re-laid-out month, a month never touched) with unchanged row counts and every check at zero.
- **A table built from nothing** gets the day layout and the reason column straight from `tables.py`: on scale 0.03 the 59 corrections were applied with their reason and all checks passed (`midlab_fresh_build_scale-0.03.txt`).
- **A full rebuild:** the output is identical to before, month by month, over every column (`fingerprint_history_before/after_v3_rebuild.txt`).
- **Rolling back:** rehearsed on dev; the rollback exposed that the current-snapshot lookup returned the newest commit rather than the head of the branch, fixed in `tables.py`.
- **A new column:** it is added the same way `correction_reason` was, as a metadata change on the table (`evolve_order_lines.py`, 0.05 s on the full history, no rebuild).
- **At 3× today's volume:** the number of day partitions still grows by one a day, not with volume **[Inference]**; the files in each get larger, not more numerous. Not measured, because 3× could not be generated.
- **Not survived without work:** the snapshot-expiry report in `maintain_tables.py` and `status.py` still rank snapshots by commit time, so after a rollback they would count abandoned snapshots as newest. This is on the backlog.
