# Improvement beyond the brief: check before publish (a gate in front of the order lines)

**Status:** Accepted (adopted by Zaydan, 16 December 2026)

## The problem it solves

The reconciliation checks in `checks.py` run after the tables are written. Until they finish, and if they do not look at the right thing, anyone who reads the table reads whatever was written.

Drill 05A-2, run as a rehearsal on a scratch copy, showed the cost. A re-sent order export had the same column names and types, but every price was 100 times larger (as if in pesewas). The layout check could not see it, every row-count check passed, and the job ended with exit code 0. August 2026 net revenue went from GHS 6,840,179 to GHS 697,305,780, about 102 times, and every promotion in that month with it. A person noticed only because the rehearsal was looking for it (`postmortems/05A-2-changed-column.md`). I then added a check for "price above the catalogue list price", but a check that runs after the write only tells you the table is already wrong.

## What I built

The order lines are written to a side branch of the Iceberg table, audited there, and only then made visible to readers. The branch is named `audit`; readers use `main`.

1. `ALTER TABLE ... CREATE OR REPLACE BRANCH audit` starts the branch at the current `main`.
2. The month (or the whole table, for a full rebuild) is written to `<table>.branch_audit`.
3. The audit runs on the branch, on the rows this run replaced:
   - the scope is not left empty if it held rows before;
   - no duplicate `(order_id, line_no)`;
   - no null required column, quantity of zero or less, or discount outside 0 to the line total;
   - no line priced above the catalogue list price.
4. All pass: `fast_forward('main', 'audit')` moves the `main` pointer to the audited snapshot and the branch is dropped. Any fail: the run stops with `GateFailed`, `main` is untouched, and the staged result stays on `audit` for inspection.

Where it is: `work/jobs/gate.py`, called from `step_order_lines` in `build_curated.py`. `checks.py` calls the same rule function for its own check afterwards, so each rule is written once. `status.py` prints `STAGED RESULT NOT PUBLISHED` when a refused result is waiting. `runbooks/recovery.md` section 8 says what to do, including the only bypass: a person publishes the branch by hand with `fast_forward` and writes down who decided and why. There is no switch to turn the gate off.

**How I tested it** (`work/drills/test_gate_pesewas.sh`, scratch copy of the raw files and scratch dataset only; evidence `work/profiling/results/gate_test_pesewas_*`):

| Step | Result |
|---|---|
| The pesewas export in place, run | Refused: "5272 lines are priced above the catalogue list price"; exit code 1 after about a minute |
| `main` after the refusal | Same snapshot as before; August still 5,283 lines and GHS 6,840,179.49 |
| The refused rows on `audit` | August GHS 697,305,780.48 there, nowhere else |
| Bad export removed, run again | Published; exit 0; gate saw 101,727 lines, 0 problems; August GHS 6,840,179.49; no branch left |
| On the real history (full rebuild and three month runs) | Gate passed with 0 problems on 5,089,479 lines and on 209,168 lines three times |

A trap found on the way (`work/profiling/results/probe_iceberg_branch_write_20261216.txt`): the obvious way to write to a branch, `writeTo(table).option("branch", "audit")`, wrote to `main` with no error. The code uses `writeTo("<table>.branch_audit")`, which the probe showed leaves `main` untouched.

## What it is worth to Nana and Adwoa

- **Nana:** a wrong figure from a bad export does not reach her numbers. The case that would have put GHS 697 million where GHS 6.8 million belongs is refused before anyone reads it. **[Inference]** that the same holds for other value-level errors the rules can see (duplicate keys, impossible discounts); only the price case was rehearsed.
- **Adwoa:** the order-lines table she reads has always passed these rules at the moment it became visible. She no longer has to compare totals before and after a load to find out.
- **A different target later:** **[Inference]** the pattern (stage, audit, publish) carries over to other writes, but the branch mechanism is specific to Iceberg tables. On a PostgreSQL target it would have to be redone (for example a staging table and a swap in one transaction). I have not built or tested that.

## What it cost

- **Run time, measured on the real history, same day, same machine.** The order-lines step in the month run: 22.4, 23.7, and 22.5 s with the gate (v8) and 20.9, 22.6, and 23.7 s without it (v5). The ranges overlap. In the full rebuild the step went from 73.6 s to 94.3 s, about +21 s. The whole full rebuild was 1,135 s with the gate against 1,043 s without, but the rebuild before the price check was added also took 1,115 s that day (1,043 s with it), so these runs do not isolate how much of the whole-job difference came from the gate. The 16 Dec adoption comparison with 50 shuffle partitions measured 991 s for the full rebuild and 162 s cold and 164 and 158 s warm for the month. In the 18 Dec follow-up, all four full rebuilds passed the gate and the 20-minute target. The warm median was 1,083 s. See the [runtime report](runtime_report.md#18-dec-full-rebuild-results) for the individual runs.
- **Storage and upkeep:** a refused result keeps its files alive until the branch is dropped or replaced by the next run; snapshot expiry will not remove it. Runbook section 8 says how to drop it.
- **Limits I know about:**
  - the events table is still written directly (its checks run afterwards);
  - the price rule catches prices that became too large, not too small;
  - Finance's corrections are applied by a later step, after the publish, and are checked afterwards;
  - a real price rise above the catalogue would be refused until a person publishes it by hand: a deliberate trade, a false alarm costs a minute, a missed one cost a month of wrong revenue in the rehearsal;
  - one rehearsed case, on the dev-sized scratch copy; the rules were not tuned on other bad inputs.
- **Next steps** (owner and effort are **[Assumption]**, my estimates): extend the gate to the events table (Zaydan, 1 day); add the "too small" price rule (Zaydan, half a day); redo the pattern for a PostgreSQL target if one is ever needed (Zaydan, 1 to 2 days). If only one happens, the events table first, because it is the one table still written without a check in front.
- **Complexity:** one more concept in the runbook and a branch to know about. The code is `gate.py` (about 100 lines) plus a few lines in the build and the status report.
