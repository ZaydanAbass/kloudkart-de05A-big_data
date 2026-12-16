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

## What would change my mind

- **Adopt category as a second partition field only if** Q2 on L2 reads under half of L1's bytes **and** L2's Q1 is not slower than L1's by more than the spread between repetitions. Otherwise ADR-002 stays day-only, with the measured numbers replacing the computed ones.
- If L4 reads clearly fewer bytes than L1 for Q2, my c4 is wrong and sorting inside the day file is a cheaper alternative worth writing into ADR-002.
- Any copy whose row count or net total differs from the source invalidates the run.

## Results

(filled in after the runs)
