# Three times today's volume: predictions written before the runs (16 Dec 2026)

**Why this exists.** The lab's generator accepts a scale of at most 2.0 (`generate_history.py`, line 847), and the supplied files are not changed, so three times today's volume could not be generated with it. ADR-001 and the runtime report therefore *inferred* the 3.0× figures from a straight line between the measured 1.0 and 2.0 points. This experiment tests that inference on a tripled copy.

**How the tripled copy is made** (`work/profiling/make_tripled_copy.py`, new dataset folder `scale-3x-copy` in the data volume; `history` is only read). Copy 0 is the history, byte for byte. Copies 1 and 2 are the same files with two columns rewritten so that nothing is removed as a duplicate of copy 0: `order_id` (`KK-n` becomes `KK-(n + 10,000,000 × k)`, in orders, and in the purchase events that point at them) and `event_id` (`ev` + n becomes `ev` + (n + 200,000,000 × k)). The rewrite is the same for the same input, so a duplicate inside the history stays a duplicate inside each copy. Dates are not moved: the same days carry three times the rows. Customers, products, sessions, the promotions list and Finance's corrections file are not multiplied (the corrections apply to copy 0 only).

**What the copy can and cannot show.** It measures run time and memory at three times the rows. It is synthetic data made from synthetic data: the number of distinct customers does not grow, and it is not what the lab's generator would produce. Every figure from it is labelled "tripled copy".

**Change under test.** None. The pipeline is the submitted one (`rejects-once`, `fast-checks`, `shuffle-50`, the check-before-publish gate). Container limits are unchanged (4 CPU, 6 GB).

## Predictions, written before the runs

The prediction under test is the straight line in ADR-001: base 991 s (full rebuild) and 162 s (month, median) plus 670 s and 58 s for each extra 1.0×.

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
- The full rebuild is one cold run (as for the other final-pipeline rebuilds); the month is three runs, the first of which is the cold one. The median of the three is compared.

**Conditions.** AC power, history server stopped, keep-awake on, nothing else running, the Spark container only; the same measuring script as the earlier series (`measure_spark.sh`).

## Results

(To be filled in after the runs.)
