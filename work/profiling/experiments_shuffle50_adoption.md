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

_Filled in after the runs (below)._
