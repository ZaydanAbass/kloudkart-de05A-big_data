# Post-mortem 05A-2: a column changed in a new export dropped beside the history (rehearsal)

- **Status:** Proposed (assistant draft, to be adopted by the owner, Zaydan)
- **Date of the event:** 2026-12-16
- **What this is:** a rehearsal I ran myself on a scratch copy of the dev raw files (dataset `drill`, `/tmp/kk_drill/drill`; the real raw files, the dev tables and the history were not touched), **before** the instructor's unannounced drill. Five kinds of change were tried, one at a time. When the instructor's drill happens, a new post-mortem is written within a day.
- **Evidence:** `postmortems/evidence/drill_05A-2_*`; generator in `work/drills/make_changed_export.py`.

## Summary

Four of five changes were stopped loudly with a clear message. **One was not caught and produced wrong numbers silently**: an export with the same column names and types but prices 100 times larger (as if in pesewas). The job finished with exit code 0, every check passed, and August 2026 net revenue went from GHS 6,840,179 to GHS 697,305,780. I found it by comparing numbers before and after, not because the pipeline said anything. I added a check that now stops it, removed the file, re-ran, and the numbers returned to the cent.

## What was tried and what the pipeline did

| # | Change in the new export | Result | Time to stop |
|---|---|---|---|
| 1 | A column renamed (`discount_ghs` to `discount_amount_ghs`) in an orders file | **Stopped loudly**, exit 1: "does not match any known schema ... missing column 'discount_ghs'; unexpected column 'discount_amount_ghs'. Nothing was processed. Check with the data owner" | 13 s |
| 2 | A column retyped (`quantity` int to text) | **Stopped loudly**: "column 'quantity' is string, expected int32" | 13 s |
| 3 | A new column (`discount_code`) | **Stopped loudly**: "unexpected column 'discount_code' (string)" | 13 s |
| 4 | Finance's corrections CSV with two columns swapped (names and values moved together) | **Stopped loudly**, exit 1: "35 unparseable line(s) in the corrections file; nothing applied". The message does not say why (column order) | not timed (the job stopped before writing) |
| 5 | A re-sent August 2026 export, same names and types, `unit_price_ghs` times 100, stamped as exported later | **Not caught.** Exit 0, "all checks passed". The later export wins (rule from ADR-003), so its lines replaced the correct ones; the 5,283 superseded lines went to the rejects table with a reason, so reconciliation still balanced | n/a |

Nothing was written by cases 1 to 4 (the run ledger shows no step; the final fingerprint equals the baseline).

## Timeline (UTC, 16 Dec)

| Time | Event |
|---|---|
| 10:58:29, 10:58:43, 10:58:58 | Cases 1, 2, 3: each stopped in 13 s |
| 10:59:57 | Case 5 run starts, finishes in 193.2 s, exit 0, all checks passed |
| about 11:03 | Before/after query by month: July 6,513,584 and September 5,134,522 unchanged; **August 6,840,179 to 697,305,780** (about 102 times) |
| 11:05:34 | The same data checked with the new rule: fails, 5,272 lines above list price |
| 11:08:48 | Recovery: the bad export removed from the copy, `build_curated.py --steps order_lines,checks` (195.0 s): all checks pass, August 6,840,179.49 again |
| 11:12:46 | Case 4 run: stopped. The original corrections file restored (byte-identical to the real dev file) |
| 11:13 | Fingerprint of all 48 months equals the baseline taken before drill 1 |

## Impact on Nana's numbers

In the rehearsal, case 5 would have multiplied one month's revenue by about 102 and every promotion in that month with it, while every pipeline signal said "fine". Had this reached the history it would have been a wrong figure in front of Nana with nothing to warn her. Cases 1 to 4 would have left her numbers as they were and the new file unprocessed, which is correct but means the newest data is missing until someone answers.

## How it was detected

Cases 1 to 4: by the pipeline, immediately. Case 5: **not by the pipeline.** I looked because I had chosen this case to find the weakness. A real occurrence of this would have shown only as a revenue figure that looks wrong to a person.

## What the runbook got right

- Section 3's claim that a footer check against the recorded schemas refuses a renamed, retyped or extra column before anything is read, and its message names the file and the column difference. True in cases 1 to 3.
- The instruction not to guess, to ask the data owner, and to leave the file unprocessed. The history stayed correct for everything before the file.

## What the runbook got wrong (and what I did about it)

1. **It implied a changed export always stops.** Only a changed layout does. A change in the meaning of a value (a unit, a currency) passes the footer check untouched. Fixed in the pipeline (below) and in the runbook, which now says what the footer check cannot see.
2. **The corrections file has no footer check.** It is a CSV read with a fixed column order; a swap is caught only by the unparseable-lines stop, with a message that does not name the cause. Runbook now says so; the message itself is not improved (open item).
3. **The runbook had no step for "numbers moved and no check failed".** Added: compare the month's total before and after the run, and use the fingerprint on unaffected months.

## Contributing factors (not people)

- The reconciliation checks count rows, not values; a row with a wrong price is still a row accounted for.
- "The latest export wins" (ADR-003) is the right rule for a re-sent month and is also what lets a wrong re-send overwrite a right month. The `superseded` rejects are a trail, not an alarm.
- Layout checks and value checks are different jobs; the pipeline only had the first.

## Follow-up actions actually taken

- **New check in `checks.py`:** "lines priced above the catalogue list price" must be 0. On the real history it is 0 of 5,089,479 lines (read-only query), so it will not fire on good data; on the case 5 data it counted 5,272 lines and stopped the run (`drill_05A-2_pesewas_checks_with_new_rule_stdout.txt`).
- Runbook updated (sections 3 and 4, change log); the pre-drill version is in git at commit da9976b.

## Follow-up not done, and limits of this rehearsal

- **The new check catches prices that are too large, not too small.** A column divided by 100 would sit below the list price and pass. In the real history every line below list price has a price of zero (10,773 lines), so a stricter rule is possible, but a legitimate price change would then also stop the run; I did not adopt it and I am not certain which trade-off Nana's team would choose.
- The corrections-file error message is still unhelpful.
- Not tried: a changed clickstream file, a changed promotions file, a changed products file, a change in only some rows of a file, and a changed export on the history itself. Only the orders and corrections files were tested.
- Case 5 used one invented change. A real one could differ (rounding, a different currency, a column swap of equal types), so passing this check is not proof that values are right.
