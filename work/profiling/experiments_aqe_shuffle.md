# Experiments: adaptive query execution and shuffle partitions

Written on 2026-12-15 **before any of these runs**, so the predictions cannot be fitted to the results.

## Setup

- Job: the one-month reprocess, `build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks`, on the final pipeline (order lines by day), 4 CPU / 6 GB, one job at a time, through `measure_spark.sh`.
- The control is the adopted set (`rejects-once`, `fast-checks`): AQE on (Spark's default), `spark.sql.shuffle.partitions` 200 (Spark's default; `spark-defaults.conf` leaves both alone). Earlier controls: 152, 155, 155 s (`v3-month-2026-02-run1..3`). A fresh control is run first and last, to see whether the machine drifts during the series.
- Each setting is run twice. A difference smaller than the spread of the controls (about 3 s so far) is called noise.
- Switches are in `work/jobs/tuning.py`: `aqe-off`, `shuffle-50`, `shuffle-800`, added on top of the adopted set with `--exp rejects-once,fast-checks,<switch>`.

## Hypotheses and predictions

| Id | Change | Why I expect this | Prediction |
|---|---|---|---|
| e1 | AQE off (200 partitions) | With AQE on, Spark merges the many small shuffle partitions into fewer tasks of about the advisory size. Off, every shuffle stage runs 200 tasks, mostly tiny, so scheduling overhead should rise. It also loses runtime join switching and skew splitting. | Slower, by less than 10% (under about 15 s) |
| e2 | 50 partitions, AQE on | AQE already coalesces 200 down to what the data needs, so a lower starting number should change little. | No difference beyond noise (within about 5 s) |
| e3 | 800 partitions, AQE on | Same reason: AQE coalesces back down, so a higher start should change little, at most a small cost to plan the extra partitions. | No difference beyond noise, or slightly slower |
| e4 | AQE off and 50 partitions | With nothing to coalesce, the setting applies directly: fewer, larger tasks mean less scheduling overhead than e1, but a risk of spill if a task grows large. | Faster than e1; compared with the control, within about 5 s, spill 0 |

## What would change my mind

- e1 faster than the control: the overhead argument is wrong for this job.
- e2 or e3 different from the control by more than the spread: AQE is not coalescing as I assumed; the stage reports (task counts per stage) will show what it did.
- Any run with spill or a kill: noted in the table, not hidden.

## Results

(filled in after the runs, in `runtime_report.md` and below)
