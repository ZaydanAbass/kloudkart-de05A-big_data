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

## Results (written 2026-12-16, after the runs; the predictions above are unchanged)

### How the runs were taken

The first series (15-16 Dec) was cut short: the PC went to sleep for about 11 hours during one run, and it was found on battery. After that the machine ran slower, so that series is only comparable within its pre-sleep and post-sleep parts and is not used (`results/NOTE_aqe_shuffle_series_interrupted.txt`). The series below was taken again from scratch: laptop on AC power (checked before, recorded at start and end of every run), history server stopped, one job at a time, two interleaved blocks (control, AQE off, 50, 800, AQE off + 50, control). All 12 runs exited 0, none has a gap in its samples, and spill was 0 MB in the five runs whose stages were inspected.

### Wall seconds, one-month reprocess (Feb 2026), final pipeline

| Setting | Runs (s, in order) | Median | Against control median (186 s) | Peak MiB |
|---|---|---:|---:|---:|
| Control (AQE on, 200) | 185, 182, 187, 196 | 186 | n/a | 5,085 |
| e1 AQE off, 200 | 195, 198 | 196.5 | +10.5 s (+5.6%) | 4,631 |
| e2 AQE on, 50 | 167, 164 | 165.5 | -20.5 s (-11%) | 4,956 |
| e3 AQE on, 800 | 201, 195 | 198 | +12 s (+6.5%) | 5,861 |
| e4 AQE off, 50 | 178, 170 | 174 | -12 s (-6.5%) | 4,980 |

The control's own spread is 182-196 s (14 s), so a difference counts only if it is clearly larger than that.

### Against the predictions

| Id | Predicted | Observed | Verdict |
|---|---|---|---|
| e1 | Slower, by under 10% (under about 15 s) | +10.5 s (+5.6%) on the medians; both runs (195, 198) sit inside or just above the control range (182-196) | Direction and size as predicted, but not distinguishable from noise with 2 runs |
| e2 | No difference beyond noise (within about 5 s) | 20.5 s faster; both runs (167, 164) are below all four controls (lowest 182) | **Prediction was wrong** |
| e3 | No difference beyond noise, or slightly slower | +12 s slower (one run 201 is above every control, the other 195 is inside the range); peak memory about 0.8 GB higher | Held ("slightly slower"); the memory rise was not predicted |
| e4 | Faster than e1; within about 5 s of the control; spill 0 | Faster than e1 by 22.5 s (yes); 12 s faster than the control (**outside** the 5 s band); spill 0 (yes) | Partly wrong |

### What the stage reports show (one run of each setting; task counts, not an explanation)

- With AQE on and 200 partitions, several stages still ran 200 tasks (for example the `count` stage with 116 MB of shuffle read: 200 tasks, median task 0.20 s). So my premise for e2 and e3, "AQE already shrinks 200 to what the data needs", did not hold for those stages. Why AQE did not shrink them was not investigated.
- With 50 partitions the same stage ran 50 tasks (median 0.58 s, stage 11 s instead of 13 s). With 800 it ran 800 tasks (median 0.07 s, about 19 s). The wall time of the whole job moved the same way as the task count: fewer tasks was faster, more tasks was slower.
- With AQE off the stages that AQE had reduced to 1 task (for example the final overwrite stage) run with 200.
- Total shuffle written is 800-930 MB and spill is 0 in all five. Nothing about the data volume changed, so the difference is in how the work is cut into tasks.
- The reading "fewer, larger tasks cost less scheduling overhead on this small job" fits all of this. It is an inference from task counts and wall times; no experiment isolated per-task overhead.

### Limits

- Two runs per setting. The control has four. With this few runs I would not claim the 12 s (e3) or 10 s (e1) differences; I do claim e2, because both its runs are below every control run.
- All runs are on the one-month job. The full rebuild has far larger shuffles (12.6 GB) and may behave differently with 50 partitions (more spill risk). Nothing here says what 50 would do there.
- The same code took 152-155 s on 15 Dec and 182-196 s on 16 Dec (both on AC power). The cause was not found. Experiment-to-experiment comparisons above are valid because they were interleaved within one session; the absolute seconds are not comparable with the 15 Dec figures.
- Adopting 50 partitions would change the pipeline, so both targets would have to be measured again. It has not been adopted.
