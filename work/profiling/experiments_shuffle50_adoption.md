# Adopting 50 shuffle partitions: hypotheses written before the runs (16 Dec 2026)

**Context.** The pipeline now includes the check-before-publish gate (`gate.py`). Measured with it (series v8, `results/run_v8-gate-*`): full rebuild 1,135 s (target 1,200); one month 186, 181, 177 s, median 181 s (target 180). The earlier interleaved experiment (`experiments_aqe_shuffle.md`) found 50 shuffle partitions about 11% faster than 200 on the month job.

**Change (one thing only).** Add `shuffle-50` to `DEFAULT_ON` in `work/jobs/tuning.py`: `spark.sql.shuffle.partitions` 50 instead of Spark's default 200. Nothing else changes.

**Hypothesis.** With 200 partitions several stages of the month job run 200 tiny tasks, so scheduling overhead is a visible share of the time (inferred from the stage reports, not isolated). 50 partitions removes most of that overhead.

**Predictions, written before the runs.**

| # | Prediction | How it would be wrong |
|---|---|---|
| s1 | Month median of three runs between 155 and 175 s, so under 180 | Median 176 s or more: the experiment's gain did not carry over to a fresh session |
| s2 | Full rebuild within 5% of 1,135 s (1,078 to 1,192 s), exit 0, still under 1,200 s | Over 1,200 s, a kill for memory (exit 137), or spill above 1,000 MB (the 200-partition rebuild spilled 462 MB) |
| s3 | Output identical: the fingerprint of all 48 months before and after equals | Any month differs: the setting must not change a value, so a difference is a bug |
| s4 | The gate passes with 0 problems on the real history | A rule fires |

**Decision rule (fixed now).** Adopt only if: exit 0 on all four runs; full rebuild under 1,200 s; month median under 180 s; fingerprints identical. If any of these fails, remove `shuffle-50` from `DEFAULT_ON`, keep the results here and report the month result of series v8 as the honest figure.

**Conditions.** Spark container 4 CPU / 6 GB unchanged; AC power; history server stopped; keep-awake on; nothing else running; the cold run is the first run of each series; the median of the three month runs is compared with the target, and the worst run is shown.

## Results

Series v9 (`results/run_v9-shuffle50-*`), 16 Dec, AC power, history server stopped, nothing else running. Settings recorded in each run log: `experiments=fast-checks,rejects-once,shuffle-50`.

| Run | Wall s | Job "done in" s | Peak memory MiB | Exit | Gate | Checks |
|---|---:|---:|---:|---:|---|---|
| Full rebuild (cold) | 991 | 975.3 | 5,940 | 0 | 5,089,479 lines, 0 problems | passed |
| Month 1 (cold) | 162 | 145.3 | 3,770 | 0 | 209,168 lines, 0 problems | passed |
| Month 2 (warm) | 164 | 148.1 | 3,772 | 0 | 209,168 lines, 0 problems | passed |
| Month 3 (warm) | 158 | 143.0 | 4,403 | 0 | 209,168 lines, 0 problems | passed |

The all-run month median was 162 s, the warm median was 161 s, and the worst run was 164 s. Compared with series v8 (200 partitions, same code, same day): full rebuild 1,135 s to 991 s (-144 s, -13%); month median 181 s to 162 s (-19 s, -10%).

| # | Prediction | Outcome |
|---|---|---|
| s1 | Month median 155 to 175 s | **Held**: 162 s |
| s2 | Full rebuild 1,078 to 1,192 s, exit 0, spill under 1,000 MB | **Faster than predicted**: 991 s, below the 1,078–1,192 s prediction band. Exit 0. Spill 229 MB (stage report `stages_local-1797434228902.md`), against 462 MB with 200 partitions: fewer, larger tasks spilled less here, not more |
| s3 | Fingerprints of all 48 table-months identical | **Held**: `fingerprint_history_before_shuffle50.txt` equals `fingerprint_history_after_shuffle50.txt` (and the before file equals the one taken after the earlier v4 rebuild) |
| s4 | Gate passes with 0 problems | **Held** on all four runs |

**Decision rule applied:** all four runs exited 0; full rebuild under 1,200 s; month median under 180 s; fingerprints identical. **Adopted.**

The [18 Dec follow-up](../runtime_report.md#18-dec-full-rebuild-results) reports one cold and three warm full rebuilds for the adopted configuration.

**What is not shown.** That the speed gain comes from fewer scheduling overheads is still an inference (the stage reports show 182 tasks in the small stages of the month run against 2,382 tasks in total in earlier runs, but I did not isolate it). One series each; the gain is measured on this machine on 16 Dec only. Memory is still close to the limit (5,940 of 6,144 MiB sampled peak).
