# Experiment: should order lines also be partitioned by category?

Written on 2026-12-16 **before any of these runs**, so the predictions cannot be fitted to the results.

## Why this is being run

ADR-002 chose to partition order lines by day only and rejected "day and category" (its Alternative C) on two things I had **computed or assumed, not measured**: that day-and-category would split 728 day files into about 2,912 small ones, and that "category is a filter that Parquet's column statistics can prune inside a day file". The brief says analysts look at the last 90 days "by day and by category", and the checklist's tuning section asks for partitioning choices to be compared on bytes scanned and runtime. This experiment replaces the assumptions with measurements.

## Setup

- **Source:** the history's current `order_lines` table (read only; its tables and tags are not touched).
- **Where the copies go:** four scratch tables in a separate namespace (`<base namespace>_layout_exp`, built by `work/profiling/category_layout_experiment.py`), all copied from the same snapshot of the source with identical rows and the same table properties as `tables.py` (format version 2). Dropped after the report is written (`--drop`).
  - **L1 `days`**: partitioned by `days(order_ts)`. This is the layout in place now.
  - **L2 `days_category`**: `days(order_ts), category`.
  - **L3 `months`**: `months(order_ts)`. The layout before the mid-lab change.
  - **L4 `days_sorted`**: `days(order_ts)`, rows ordered by category inside each file, to give Parquet's min/max statistics a chance to prune category.
- **Why history and not the dev copy:** dev holds a small fraction of the rows, too few for file sizes or pruning to mean anything. Reading the history does not change it.
- **Queries**, each run as a Spark job with the result thrown away (noop sink), with a job description naming layout, query and repetition, so the Spark UI's scan figures can be read per query:
  - **Q1**, the brief's query: last 90 days, net revenue and lines **by day and category**, no category filter.
  - **Q2**, the same for **one category** (a `WHERE category = ...` filter), last 90 days.
  - **Q3**, Q1 over the last 7 days.
- **Repetitions:** 5, interleaved (every layout once per query per round) so a slow moment hits all layouts alike. Repetition 1 is reported as cold, the rest as warm. Machine on AC power, nothing else started by me.
- **Measured:** data files and size per layout (from the `files` metadata table), wall seconds per query, and bytes and rows read per query from the history server (`layout_scan_report.py`).

## Hypotheses and predictions

| Id | Prediction | Why |
|---|---|---|
| c1 | File counts: L1 728, L2 about 2,900 (728 days x 4 categories), L3 24 | Each day has all four categories (checked in the data when ADR-002 was written); month files are the old layout. |
| c2 | **Q1 (the brief's query): L2 is no faster than L1, and probably slower** (more files and tasks to open); bytes read for L2 are the same as L1 or somewhat larger | The query needs every category, so no file can be skipped; it only adds file-open overhead and loses some compression. |
| c3 | **Q2 (one category): L2 reads about a quarter of L1's bytes. L1 reads about as many bytes as it does for Q1** (no pruning inside a day file); L2's runtime is not clearly faster than L1's | Every day file of L1 holds all four categories, so min/max statistics cannot rule out any file; at about 130 KB per file the gain in bytes may be eaten by overhead. |
| c4 | **L4 (sorted by category) reads no fewer bytes than L1 for Q2** | A day file is small enough to be a single row group, so sorting inside it leaves one min/max range covering all four categories. If this is right, the ADR sentence about statistics pruning category inside a day file is wrong and must be corrected. |
| c5 | L3 (months) reads more lines than L1 for Q3 (7 days) and is no slower for the 90-day queries, as measured before for L1 against L3 | Repeats ADR-002's earlier result on a fresh copy, as a check that the copies behave like the real tables. |

Note 1 (c3): the chosen category holds 35% of the lines, not 25%, because the categories are not equal in size.

## What would change my mind

- **Adopt category as a second partition field only if** Q2 on L2 reads under half of L1's bytes **and** L2's Q1 is not slower than L1's by more than the spread between repetitions. Otherwise ADR-002 stays day-only, with the measured numbers replacing the computed ones.
- If L4 reads clearly fewer bytes than L1 for Q2, my c4 is wrong and sorting inside the day file is a cheaper alternative worth writing into ADR-002.
- Any copy whose row count or net total differs from the source invalidates the run.

## Results (written 2026-12-16, after the runs; the predictions above are unchanged)

Runs: `results/run_cat-layout-exp-run2_20261216T092303Z.*` (build, 5 interleaved repetitions, AC power, exit 0), scan figures `results/layout_scan_local-1797412991154.md`, file figures `results/layout_filebytes_history_20261216.txt`. A first attempt (`run_cat-layout-exp_20261216T092040Z`) ran out of memory while writing the day-and-category copy and was repeated with a per-task sort on the write (`NOTE_category_layout_first_attempt_failed.txt`). All four copies hold 5,089,479 rows with the same net total as the source, and each query returned identical results on all four layouts (checked by the script before timing).

### Files per layout

| Layout | Data files | Total MB | Average KB | Smallest to largest KB |
|---|---:|---:|---:|---|
| days (in place now) | 728 | 97.4 | 137 | 71 to 374 |
| days_category | 2,912 | 120.6 | 42 | 14 to 244 |
| months | 24 | 95.1 | 4,059 | 2,833 to 6,067 |
| days_sorted | 728 | 97.4 | 137 | 71 to 379 |

### What a reader must open (from file metadata: partition values and column bounds), last 90 days, and last 7 days

Q2's category is "Phones and Accessories", the category with the most lines (267,536 of the 759,730 lines in the 90 days, 35%).

| Query | days | days_category | months | days_sorted |
|---|---|---|---|---|
| Q1, 90 days, by day and category: files / MB / rows | 90 / 14.50 / 759,730 | **360 / 17.54 / 759,730** | 3 / 14.49 / 774,684 | 90 / 14.50 / 759,730 |
| Q2, 90 days, one category: files / MB / rows | 90 / 14.50 / 759,730 | **90 / 6.17 / 267,536** | 3 / 14.49 / 774,684 | 90 / 14.50 / 759,730 |
| Q3, 7 days: files / MB / rows | 7 / 1.08 / 56,603 | 28 / 1.33 / 56,603 | 1 / 4.83 / 256,672 | 7 / 1.08 / 56,603 |

### Wall seconds, warm median (minimum to maximum), 4 warm repetitions

| Query | days | days_category | months | days_sorted |
|---|---|---|---|---|
| Q1 | 0.68 (0.42 to 1.07) | **1.36 (1.22 to 1.76)** | 0.69 (0.62 to 0.73) | 0.54 (0.44 to 0.60) |
| Q2 | 0.42 (0.41 to 0.54) | 0.46 (0.34 to 0.61) | 0.42 (0.33 to 0.47) | 0.44 (0.36 to 0.72) |
| Q3 | 0.16 (0.14 to 0.17) | 0.17 (0.16 to 0.21) | 0.24 (0.21 to 0.34) | 0.13 (0.12 to 0.15) |

### Against the predictions

| Id | Predicted | Observed | Verdict |
|---|---|---|---|
| c1 | 728 / about 2,900 / 24 files | 728 / 2,912 / 24; day-and-category is also 24% larger on disk (120.6 against 97.4 MB) | Held |
| c2 | Q1 no faster on days_category, probably slower; bytes same or somewhat larger | 1.36 s against 0.68 s (twice as slow; its fastest warm repetition, 1.22 s, is slower than the slowest on days, 1.07 s); 360 files against 90; 17.5 against 14.5 MB; 90 scan tasks against 23 | Held |
| c3 | Q2 on days_category reads about a quarter of days' bytes; days reads as much for Q2 as for Q1; days_category not clearly faster | Reads 43% of the bytes (6.17 against 14.50 MB), not a quarter; days reads 14.50 MB and 759,730 rows for Q2 as for Q1; runtime 0.46 s against 0.42 s: not faster | Mostly held; **the quarter was wrong** (note 1) |
| c4 | days_sorted reads no fewer bytes than days for Q2 | 90 files, 14.50 MB and 759,730 rows, identical to days: every day file's category bounds still include all four categories | Held (at file level) |
| c5 | months reads more lines for 7 days (256,672 against 56,603) and is no slower for 90 days | Rows as computed; 90-day Q1 0.69 s against 0.68 s | Held |

Note 1 (c3): the chosen category holds 35% of the lines, not 25%, because the categories are not equal in size.

### Decision against the rule written beforehand

The rule was: adopt category as a second partition field only if Q2 on days_category reads under half of days' bytes **and** Q1 on days_category is not slower than days by more than the spread between repetitions. The first part is met (43%). The second is not (twice as slow, and its fastest warm repetition (1.22 s) is slower than the slowest on days (1.07 s)). **Result: ADR-002 stays day-only.** The brief's own question is Q1, which groups by category without filtering on it, and that is the query that gets worse.

### Limits

- Sub-second queries on a laptop that varied by day: only the ratio within this one interleaved series is claimed, not the seconds.
- One volume (today's, scale 1.0) and one category for Q2. A rarer category would read a smaller share on days_category, and a gain would be larger; I did not run it.
- **Row-group level was not inspected.** Iceberg's `split_offsets` was empty for these files, so I do not know how many row groups each file has. That days_sorted did not prune rests on file-level category bounds and on the scan reading the same 759,730 rows as days; it does not prove no row group was skipped inside a file.
- **Spark's own "input bytes" figure for the scan was not used.** It reads 0.6 MB for Q1 on days but 6.2 MB for Q2 on the same files, which I cannot explain, so the table above uses file sizes from the metadata instead (`layout_scan_local-1797412991154.md` keeps the raw figures).
- A bulk copy of two years into days_category ran out of the 4 GB driver heap with the default write and needed a per-task sort. This was a one-off bulk copy, not the pipeline's per-day or per-month writes.

## Addendum: category on its own (written 2026-12-16, **before** this run)

The checklist's tuning section lists "partitioning: by day, month or category", so category on its own is a layout to compare, separate from day-and-category. A sixth layout, **L5 `category`** (partitioned by `category` only, no time field), is built from the same snapshot and run beside `days` in one interleaved series (`--layouts days,category --steps build,run,filebytes`). `days` is the in-place layout and the baseline.

| Id | Prediction | Why |
|---|---|---|
| c6 | L5 has only a handful of data files (4 to 8), each tens of MB | Four partitions, each about a quarter of 97 MB; Iceberg splits a file only at its target size, far above this. |
| c7 | **Q1 (the brief's query) on L5 reads the whole table: about 5,089,479 rows, not 759,730**, and is slower than `days` | Every category has lines on every day, so no partition can be skipped (note 2). |
| c8 | Q2 (one category) on L5 reads only that category's files: about 1.8 million rows (all of that category's lines over two years), against 267,536 on `days_category` and 759,730 on `days`; slower than `days_category` | The category is pruned but the time window is not. |
| c9 | Q3 (7 days) on L5 reads the whole table again and is the slowest layout of the series for Q3 | A 7-day window cannot be skipped. |

Note 2 (c7): every category has lines on every day of the two years, so the 90-day window cannot skip any partition. With files this large there is probably one row group per file, so statistics on `order_ts` cannot skip anything either. Not verified: row-group counts are not in the metadata.

**Decision rule, as before:** category on its own replaces day only if the brief's query (Q1) and the 7-day query (Q3) are not slower than `days` by more than the spread between repetitions. I expect it to fail both.

**What would change my mind:** Q1 on L5 reading far fewer than 5 million rows (then row-group or file statistics on `order_ts` do prune, and my c7 reasoning is wrong).

### Addendum results: category on its own (run `results/run_cat-only-exp_20261216T093745Z.*`, scan figures `results/layout_scan_local-1797413873527.md`, file figures in its stdout)

Both copies hold 5,089,479 rows with the source's net total, and all three queries return identical results on both. Five interleaved repetitions, AC power, exit 0. The scratch tables were dropped afterwards.

| Measure | days (baseline) | category only |
|---|---:|---:|
| Data files / average size | 728 / 137 KB | **4 / 22 MB** (11 to 33 MB) |
| Total size | 97.4 MB | 86.5 MB |
| Q1, 90 days by day and category: files opened / MB / rows read | 90 / 14.5 / 759,730 | **4 / 86.5 / 5,089,479** |
| Q1 warm median (min to max) | 0.65 s (0.61 to 0.72) | 0.53 s (0.44 to 0.86) |
| Q2, one category: files / MB / rows read | 90 / 14.5 / 759,730 | 1 / 31.8 / 1,936,009 |
| Q2 warm median | 0.60 s (0.40 to 1.18) | 0.53 s (0.38 to 1.14) |
| Q3, 7 days: files / MB / rows read | 7 / 1.08 / 56,603 | **4 / 86.5 / 5,089,479** |
| Q3 warm median | 0.19 s (0.13 to 0.23) | **0.31 s (0.28 to 0.46)** |

| Id | Predicted | Observed | Verdict |
|---|---|---|---|
| c6 | 4 to 8 files, tens of MB each | 4 files, 11 to 33 MB | Held |
| c7 | Q1 reads the whole table (about 5,089,479 rows) **and is slower than days** | Reads the whole table: 5,089,479 rows, 6.7 times as many as days. **Not slower**: 0.53 s against 0.65 s, and the ranges overlap | Rows held; **the timing prediction was wrong** |
| c8 | Q2 reads that category's lines over two years, about 1.8 million; slower than days_category | 1,936,009 rows (7% above my figure). days_category was not in this series, so the comparison cannot be made; against days, 0.53 s against 0.60 s, no difference | Rows held; timing comparison not tested |
| c9 | Q3 reads the whole table and is the slowest | 5,089,479 rows against 56,603 (90 times as many); 0.31 s against 0.19 s, ranges do not overlap | Held |

Note 2 (c7): every category has lines on every day of the two years, so the 90-day window cannot skip any partition. With files this large there is probably one row group per file, so statistics on `order_ts` cannot skip anything either. Not verified: row-group counts are not in the metadata.

**Decision against the rule written beforehand** (category on its own replaces day only if Q1 and Q3 are both not slower than days beyond the spread): Q1 passes (not slower), Q3 fails (0.28 s, its fastest repetition, is slower than days' slowest, 0.23 s). **Result: ADR-002 stays day-only.**

What the timings do and do not say: the whole table is 86 MB, so reading all of it takes about half a second on four cores and the time hardly separates the layouts. What separates them is how much has to be read: 6.7 times the rows for the 90-day question and 90 times for the 7-day question. At today's volume that is hidden by the small table; the cost of reading the whole table grows with the table, whereas a day layout reads only the window **[Inference, not measured at larger volume]**. Spark's own scan-byte figure reads 0.0 MB for the category-only layout and was not used (see the earlier limits).
