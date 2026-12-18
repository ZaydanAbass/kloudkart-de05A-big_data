# Three times today's volume: predictions written before the runs (16 Dec 2026)

**Why this exists.** The lab's generator accepts a scale of at most 2.0 (`generate_history.py`, line 847), and the supplied files are not changed, so three times today's volume could not be generated with it. ADR-001 and the runtime report therefore *inferred* the 3.0× figures from a straight line between the measured 1.0 and 2.0 points. This experiment tests that inference on a tripled copy.

**How the tripled copy is made** (`work/profiling/make_tripled_copy.py`, new dataset folder `scale-3x-copy` in the data volume; `history` is only read). Copy 0 is the history, byte for byte. Copies 1 and 2 are the same files with two columns rewritten so that nothing is removed as a duplicate of copy 0: `order_id` (`KK-n` becomes `KK-(n + 10,000,000 × k)`, in orders, and in the purchase events that point at them) and `event_id` (`ev` + n becomes `ev` + (n + 200,000,000 × k)). The rewrite is the same for the same input, so a duplicate inside the history stays a duplicate inside each copy. Dates are not moved: the same days carry three times the rows. Customers, products, sessions, the promotions list and Finance's corrections file are not multiplied (the corrections apply to copy 0 only).

**What the copy can and cannot show.** It measures run time and memory at three times the rows. It is synthetic data made from synthetic data: the number of distinct customers does not grow, and it is not what the lab's generator would produce. Every figure from it is labelled "tripled copy".

**Change under test.** None. The pipeline is the submitted one (`rejects-once`, `fast-checks`, `shuffle-50`, the check-before-publish gate). Container limits are unchanged (4 CPU, 6 GB).

## Predictions, written before the runs

The original prediction used the 16 Dec adoption baseline: 991 s for the full rebuild and 162 s for the all-run month median, plus 670 s and 58 s for each extra 1.0×. [ADR-001](../decisions/ADR-001-spark-on-one-machine.md#the-flip-points) also records a later estimate using the 18 Dec warm median.

| # | Prediction | How it would be wrong |
|---|---|---|
| t1 | Full rebuild about 2,330 s (39 minutes); "held" if between 1,980 and 2,680 s (within 15%) | Outside that band, or a kill (exit 137) |
| t2 | One month (Feb 2026) median of three runs about 280 s (4.7 minutes); "held" if between 238 and 322 s | Outside that band |
| t3 | Raw rows are exactly three times the history's: 323,770,164 events and 15,930,870 order lines; curated rows exactly three times too: 322,479,930 events and 15,268,437 order lines; month run 13,259,103 events and 627,504 order lines | Any count differs: the copy or the pipeline is wrong, and the run is not used until explained |
| t4 | The gate and all reconciliation checks pass (0 problems) | A rule fires or a check fails |
| t5 | Peak memory reaches the container limit's neighbourhood (at least 6,000 MiB; 5,940 MiB at 1.0×, 6,017 MiB at 2.0×) and spill is larger than at 1.0× (229 MB) | Peak under 6,000 MiB and spill not larger |

**My own expectation, recorded so that it can be checked:** I expect the line to *under-estimate* the full rebuild, because memory was already nearly full at 2.0× and more spilling adds time a straight line does not see. The month should sit closer to the line. If the container is killed for memory, that is the result: "does not complete at 3× on this machine".

**Decision rule (fixed now).**
- Nothing is tuned for this test and the limits are not raised (numbers with raised limits do not count). Whatever happens is reported as it is.
- If t3 fails, the copy or the code is checked first and the run is repeated; the failed run is kept as evidence.
- Documents are updated from "inferred" to "measured on a tripled copy" only for figures from a run with exit 0, t3 and t4 holding. A kill or a miss is written up as such, with the predicted figure beside it.
- The full rebuild at 3.0× is one cold run; the month is three runs, the first of which is the cold one. The median of the three is compared.

**Conditions.** AC power, history server stopped, keep-awake on, nothing else running, the Spark container only; the same measuring script as the earlier series (`measure_spark.sh`).

## Results

Run on 16 Dec 2026, AC power, history server stopped, nothing else running, the Spark container only (4 CPU / 6 GB, unchanged). Evidence: `results/make_tripled_copy_20261216.txt`, `results/run_triple-full-rebuild-cold_*`, `results/run_triple-month-steps-2026-02-run1..3_*` (the month series used for the comparison), `results/run_triple-month-2026-02-run1..3_*` (first month series, see the note below), `results/stages_local-1797441515119.md` (full rebuild), `results/stages_local-1797444451377.md` (first-series month run 1), `results/task_totals_20261216.txt`.

| Run | Wall s | Job "done in" s | Peak memory MiB (sampled) | Exit | Gate | Checks |
|---|---:|---:|---:|---:|---|---|
| Full rebuild (cold) | 2,920 (48.7 min) | 2,901.1 | 6,065 | 0 | 15,268,437 lines, 0 problems | passed |
| Month 1 (cold), `--steps events,order_lines,checks` | 269 | 252.3 | 5,806 | 0 | 627,504 lines, 0 problems | passed |
| Month 2, same steps | 278 | 260.6 | 6,140 | 0 | 627,504 lines, 0 problems | passed |
| Month 3, same steps | 272 | 255.1 | 5,888 | 0 | 627,504 lines, 0 problems | passed |

Month median 272 s (4.5 minutes; worst 278 s). These three runs use the same steps as the 1.0× month series (v9) and the 2.0× month runs, so they are the comparison.

**Note on a first month series that is not like for like.** I first ran the month with every pipeline step (products, promotions, Finance's corrections, the corrections reject table and their application, as well as events, order lines and checks): 321, 312 and 316 s (median 316 s, peak 6,023, 5,983 and 5,967 MiB; `run_triple-month-2026-02-run*`). The 1.0× series had been timed with `--steps events,order_lines,checks`, so that first series had an all-run median 44 s higher and covered a wider set of steps. I noticed this when reading the step lists, re-ran with the same steps, and kept the first series as evidence of what a month with all steps costs at 3.0×. It was not used for t2.

| # | Prediction | Outcome |
|---|---|---|
| t1 | Full rebuild about 2,330 s; held if 1,980 to 2,680 s | **Missed**: 2,920 s, 25% above the line and 240 s above the band. Exit 0, so it completes |
| t2 | Month median about 280 s; held if 238 to 322 s | **Held**: 272 s (269, 278, 272), 8 s under the line, inside the band. Memory was nearly at the limit on one run (6,140 of 6,144 MiB) |
| t3 | Row counts exactly three times | **Held** for the build (note 1) |
| t4 | Gate and checks pass | **Held** on all four runs |
| t5 | Peak at least 6,000 MiB and more spill than at 1.0× | **Held** for the full rebuild: 6,065 MiB; spill 14,106 MB against 229 MB for the same pipeline at 1.0× (series v9). The month's peaks were 5,806, 6,140 and 5,888 MiB |

Note 1 (t3): the copy's Parquet footers hold 323,770,164 events and 15,930,870 order lines; the curated tables hold 322,479,930 events and 15,268,437 order lines. The month run's gate saw 627,504 order lines (3 × 209,168). The month's event count (13,259,103) is not printed by the run; the event table total stayed at 322,479,930 after each month run and the reconciliation passed.

**My own expectation** (the line would under-estimate the full rebuild) **held in direction and in size**. The month, which does not carry the whole history through the memory-heavy stages, came close to the line (272 s against 280 s).

**Where the time went (full rebuild, stage report).** 170 completed stages; shuffle written 38,069 MB; spilled to disk 14,106 MB. The largest single spill is stage 18, a count after a shuffle: it read 7,651 MB of shuffle data and spilled 7,578 MB of it (305 s). The next largest are stages 194 and 208 (2,504 MB and 2,303 MB) and stage 192 (1,659 MB). I did not trace each stage back to a pipeline step. At 1.0× on the final pipeline the whole rebuild spilled 229 MB. So the extra time is consistent with the work no longer fitting in 6 GB and going through disk. That reading is an **[Inference]**: I did not run the same job with more memory, because figures with raised limits do not count.

**The slope.** From the measured 1.0 (991 s) to the measured 3.0 (2,920 s) the rebuild costs about +965 s per extra 1.0×, 44% more than the +670 s that the earlier 1.0 to 2.0 points gave. The cost per extra volume rises as memory runs out. For the month: 162 s to 272 s, about +55 s per extra 1.0×, close to the +58 s that the 1.0 to 2.0 points gave, so the month is roughly linear where the full rebuild is not.

**Decision rule applied.** t3 and t4 hold, every run exited 0, so the 3.0 figures go into the documents as "measured on a tripled copy". The missed t1 is reported beside the prediction. Nothing was tuned and no limit was raised.

**What this does not show.**
- The copy is synthetic data made from synthetic data: customers, products, sessions and the promotion list are not multiplied, and Finance's corrections apply to copy 0 only. It is not what the lab's generator would produce at 3.0.
- The full rebuild is one cold run, so there is no spread for it; the month has three runs. The month at 3.0× reached 6,140 of 6,144 MiB on one run, so a kill for memory was close.
- The 1.0× and 3.0× measurements used the final pipeline. The separate 2.0× measurements (1,674 s for the rebuild and 202 s for the all-run month median) used the older monthly layout and were not repeated.
- Whether a bigger or better-tuned setup brings 3.0 inside the targets was not tested.

## Single-machine report on the same 3.0× copy, 18 Dec

DuckDB 2.0.1 ran with four threads and a 5,000 MB engine limit inside the same 4 CPU / 6 GiB container. It completed in **1,159 s** with **5,870 MiB** peak sampled memory. The Spark report phase took **356 s** after the curated build. The comparison matched **74 promotions and 17 columns per promotion**. DuckDB reads the raw copy and produces the report. Spark's separate curated rebuild also creates tables and rejects and runs reconciliation.

- [DuckDB timing](results/single_duck-labbox-scale-3x-copy-run1_20261218T152451Z.summary.txt), [Spark report timing](results/run_triple-promo-perf-run1_20261218T154412Z.summary.txt), and [comparison output](results/compare_single_machine_scale-3x-copy.txt).
- The original stats sampler also captured rows from a separate 4 GiB Spark container. Its rows were removed using the recorded container-limit column. The summary's CPU, peak and sample count were recalculated from the 6 GiB Lab 5A rows. The command's wall time was unaffected. The wrapper now addresses the intended container directly.

Reproduce the two timed phases from the repository root:

```bash
work/single_machine/measure_single_machine.sh duck-labbox-scale-3x-copy-run1 labbox scale-3x-copy
work/profiling/measure_spark.sh triple-promo-perf-run1 promo_performance.py --dataset scale-3x-copy
```
