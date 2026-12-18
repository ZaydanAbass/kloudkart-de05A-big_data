# Recovery runbook: Kloud Kart history pipeline

First written before any incident drill (git commit da9976b), then revised on 2026-12-16 after the two
rehearsals on a scratch copy of the dev data (`postmortems/05A-1-killed-write.md` and
`postmortems/05A-2-changed-column.md`). The changes are listed in the change log at the end. Every command
below was written against the real jobs in `work/jobs/`; try it on a scratch dataset before trusting it on `history`.

Run all commands from the project folder. In Git Bash on Windows, set `MSYS_NO_PATHCONV=1` first so the
`/home/...` paths are not rewritten.

```bash
export MSYS_NO_PATHCONV=1
JOB="docker compose exec -T spark spark-submit /home/jovyan/work/jobs"
```

Use `--dataset dev` to practise and `--dataset history` for the real tables.

## 0. Rules that hold in every incident

1. **Raw exports are never touched.** No step of this runbook edits, moves or deletes a file under
   `/home/jovyan/data`. Everything is repaired by re-running a job against them.
2. **One writer at a time.** The catalog is a file-system catalog and is safe for a single writer only.
   Before any repair confirm nothing is running (section 1, step 2).
3. **Read first, change second.** Section 1 changes nothing. Do not start a repair until you have read
   what state the tables are in.
4. **Tables never half-update.** Each write is one Iceberg commit: a table shows either the old rows or the
   new rows, never a mixture. A killed write leaves unreferenced files, not a damaged table.
5. **Write down what you saw** (run id, snapshot ids, counts) before repairing. The post-mortem needs it.

## 1. First ten minutes, for any incident

1. Read the state:

   ```bash
   $JOB/status.py --dataset history
   ```

   It prints the last runs from the run ledger, flags any step that **STARTED, NEVER FINISHED**, and shows
   each table's newest snapshots, row counts and tags. A table that does not exist yet (a first build
   killed early) is reported as such, not as an error. A killed run's "STARTED, NEVER FINISHED" line stays
   in the ledger for good: after a recovery it does **not** mean the problem is still there (see step 5).
2. Confirm nothing is still running. The job runs inside the `spark` container:

   ```bash
   docker compose exec spark bash -c 'ps -eo pid,etime,args | grep -c "[s]park-submit"'
   ```

   `0` means no Spark job is running. A job still running is not an incident: wait for it.
3. Decide which section applies:

   | You see | Go to |
   |---|---|
   | A step is `STARTED, NEVER FINISHED`, or the job output stops mid-run | section 2 |
   | The job stopped at the start with `SchemaDriftError` and the file path | section 3 |
   | A check failed (`CHECKS FAILED`) | section 4 |
   | A finished run produced wrong numbers and you want the previous state back | section 5 |

## 2. A job was killed mid-write (drill 05A-1)

**What it looks like.** `status.py` shows a step started and never committed. Output may stop in the middle
of a step. The table's snapshot list does **not** contain a new snapshot for that step.

**What state the tables are in.**

| Table | State |
|---|---|
| The one being written | Unchanged: its newest snapshot is the one from the last committed run. Unreferenced data files may be left on disk. |
| Tables written earlier in the same run | New (committed). |
| Tables later in the run | Old. |

Because a full rebuild or a month run writes events, then order lines, then corrections, a run killed
between steps leaves the tables **consistent with each other only after the run is finished**. Do not read
the promotion table until the run has been completed.

**Steps.**

1. Section 1 (read state, confirm nothing runs). Write down the run id and the step that never finished.
2. Prove the interrupted table is intact: its newest snapshot id must equal the one the ledger recorded for
   that table at the last committed run, and its row count must equal that run's `rows`.

   ```bash
   $JOB/status.py --dataset history --runs 2
   ```
3. Finish the run. Re-run from the step that never finished. Every step overwrites its own rows in one
   commit, so repeating it is safe:

   ```bash
   # full rebuild was killed during the events step:
   $JOB/build_curated.py --dataset history
   # one month was killed (example 2026-02): the month command, without the corrections step
   $JOB/build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks
   ```
4. Look for orphan files. List first, delete second, and only while nothing is writing. Files younger than
   24 hours are refused by Iceberg's SQL procedure, so use the short interval (the job then uses the Action
   API). **Use `--list-only` for the listing.** Without it the job also compacts and rewrites manifests, which
   commits new snapshots in the middle of an incident (found in the 05A-1 rehearsal):

   ```bash
   $JOB/maintain_tables.py --dataset history --tables events,order_lines --orphan-min-age-hours 0 --list-only
   ```

   The line `orphans: N unreferenced data file(s)` is a list, not a deletion. Read the five paths it prints:
   they must be under the table's `data/` folder and carry the time of the killed run. Then:

   ```bash
   $JOB/maintain_tables.py --dataset history --tables events,order_lines --orphan-min-age-hours 0 --apply
   ```

   `--apply` also compacts and rewrites manifests (one new snapshot per table) and expires snapshots older
   than the retention settings; tagged snapshots are kept. A listing afterwards (`--list-only`) must show
   `orphans: 0`.
5. Prove the state: `build_curated.py ... --steps checks` must print `all checks passed`, and the month
   fingerprint must match the one taken before (`fingerprint.py`, section 6). The recovery run has its own run
   id, so `status.py` keeps showing the killed run's step as STARTED, NEVER FINISHED; that line is history, and
   the fingerprint, the checks and the snapshot list are the proof.

**Do not** delete files by hand in the warehouse folder, and do not re-run with `down -v`.

## 3. A new export has a changed column (drill 05A-2)

**What it looks like.** The job stops before processing anything and prints `SchemaDriftError` with the
file path and the exact column difference, for example `column 'price_pesewas' is double, expected int64` or
`unexpected column 'discount_code'`. The run ledger has no new step: nothing was written.

**Why it stops.** Every raw Parquet file's footer is compared with the schema recorded in `work/jobs/schemas.py`
before any row is read. A file matching no known layout is refused, not absorbed. Rehearsed: a renamed, a
retyped and an extra column each stopped the job in 13 s with the file and the column named.

**What this does not cover (found in the 05A-2 rehearsal).**

- **A change in the meaning of a value** with the same names and types (money in pesewas, a different
  currency). The footer is identical, the job finishes with exit code 0 and every row-count check passes. The
  rehearsal multiplied one month's revenue by about 102 and nothing complained until the new check
  `lines priced above the catalogue list price` (section 4) was added. After any new export, compare the
  month's revenue before and after the run and the fingerprint of the months that should not have moved.
- **Finance's corrections CSV** has no footer: it is read by column position. A swap of columns stops the
  job with `N unparseable line(s) in the corrections file; nothing applied`, which does not say why; open
  the file and compare its header with `schemas.py`.
- Not rehearsed: clickstream, promotions and products files with a changed layout (the same footer check
  applies to the clickstream).

**Steps.**

1. Section 1. Confirm the tables are unchanged (the newest snapshots are those of the last committed run).
2. Read the error: which file, which column, what it is now. Inspect the footer only (no data):

   ```bash
   docker compose exec spark python -c "import pyarrow.parquet as pq,sys; print(pq.read_schema(sys.argv[1]))" <path from the error>
   ```
3. Decide with the data owner (the platform team) what the change means: a rename, a retype, a new column,
   a removed column. Do not guess. Until it is answered, the new file stays unprocessed and the history in
   the curated tables stays as it was (still correct for everything before the file).
4. If the change is intended and understood, add it as a **new** known layout in `schemas.py` (never
   loosen an existing one), add the mapping to the common vocabulary in `normalise.py`, and test on `dev`
   with the new file beside it. The checks must pass and the fingerprints of the older months must be
   unchanged.
5. Reprocess only the affected month(s) with the month command (section 2, step 3). Run the checks.

## 4. A check failed

`CHECKS FAILED` lists every failing rule with counts. The reconciliation rows of that run are in
`lake.<namespace>.reconciliation`.

| Message | Meaning | Action |
|---|---|---|
| `raw N != curated M + rejected K` | Rows lost or added between raw and curated | Rebuild the affected month; if it persists, do not publish, investigate `rejects` |
| `N raw rows are neither curated nor rejected` | The anti join found rows with no reason | Same as above; this is the failure the checks exist to catch |
| `arrival lag D days exceeds KK_MAX_ARRIVAL_LAG_DAYS` | An event arrived later than a month run reads | Raise `KK_MAX_ARRIVAL_LAG_DAYS`, record why, rebuild affected months |
| `N corrected lines still carry the old discount` | Finance's corrections are not applied | Run `build_curated.py --steps corrections,checks` |
| `event_id values appear more than once` | De-duplication failed | Full events rebuild; do not patch rows |
| `N lines are priced above the catalogue list price` | A price column changed meaning (unit or currency) in a new or re-sent export | Do not publish. Find the export (`source_export_date` on the offending lines), take it out of the raw folder copy, ask the data owner, re-run the month and compare revenue before and after. It will not fire for prices that became too small |

## 5. Roll back to a previous state

Every committed write is a snapshot. List them with `status.py`, then either read the old state or make it
current again. Reading old state changes nothing:

```sql
SELECT count(*) FROM lake.kk.order_lines VERSION AS OF <snapshot_id>;
SELECT count(*) FROM lake.kk.order_lines VERSION AS OF 'finance_corrections_before';
```

Making an old snapshot current again (history keeps the newer snapshots until they expire):

```sql
CALL lake.system.rollback_to_snapshot('kk.order_lines', <snapshot_id>);
```

Roll back **tables that belong together** (events and order lines) to snapshots from the same run, then
re-run the run's later steps. Run `build_curated.py --steps checks` after.

## 6. Re-running a month, and proving it changed nothing

```bash
$JOB/fingerprint.py --dataset history --month 2026-02 > before.txt
$JOB/build_curated.py --dataset history --month 2026-02 --steps events,order_lines,checks
$JOB/fingerprint.py --dataset history --month 2026-02 > after.txt
diff before.txt after.txt     # no output = identical rows and values
```

The fingerprint is a row count plus a hash of every column, so a changed value shows up even when the
count is the same.

## 7. Routine care

Run `maintain_tables.py` (report and compact, deletes only listed) after each full rebuild; add `--apply`
when nothing is writing.

**The two bookkeeping tables, `run_ledger` and `reconciliation`, collect tiny files.** Every step of every run adds
one (the run diary reached 536 files of 2 KB, the reconciliation table 204, after two days of runs). I first thought
this explained why the one-month reprocess got slower; **it did not**: after compacting them (536 to 4 files, 204
to 1) the month run had the same number of tasks (2,382). The v6 February runs took 190, 183, and 176 s after compaction. The v5 runs before compaction took 177, 183, and 177 s. See the [timing summary](../profiling/results/run_summaries.md#16-dec-historical-spark-series-v4-to-v9). Compacting them is
still harmless housekeeping, so do it every few runs:

```bash
$JOB/maintain_tables.py --dataset history --tables run_ledger,reconciliation
``` Evidence snapshots are protected by tags (`finance_corrections_before`,
`finance_corrections_after`); do not drop those tags.

## 8. The gate refused to publish the order lines

**What it looks like.** `build_curated.py` stops in the order-lines step with `GateFailed: not published, order_lines
is unchanged: ...` and a list such as `5272 lines are priced above the catalogue list price`. The run ledger shows
the step as `failed`. `status.py` ends the `order_lines` block with `STAGED RESULT NOT PUBLISHED`.

**What it means.** The new rows were written to a side branch called `audit` and checked there. They broke a
rule, so `main` (what Adwoa reads) was never touched: the snapshot, the row counts and the revenue are
what they were before the run. Nothing needs rolling back.

**Steps.**

1. Run `status.py` and confirm the `order_lines` snapshot is the one from the last good run.
2. Look at what was refused, without publishing it:

   ```sql
   SELECT ... FROM lake.<namespace>.order_lines.branch_audit WHERE <the rows named in the message>
   ```
3. Find the cause. For a price above list: the export is named in `source_export_date` of the offending lines.
   Take it out of the raw folder copy, ask the data owner, and re-run the same command. A re-run replaces the
   `audit` branch, so there is nothing to clean up if the next run publishes.
4. If a person decides the refused rows are right (for example a deliberate price rise that really is above the
   catalogue), write down who decided and why, then publish by hand:
   `CALL lake.system.fast_forward('<namespace>.order_lines', 'main', 'audit')`. This is the only bypass. There is no
   switch that turns the gate off, so a bypass is always a recorded decision.
5. If the refused result is not wanted and no re-run is coming, drop it: `ALTER TABLE lake.<namespace>.order_lines DROP BRANCH audit`.
   A branch keeps its files alive: snapshot expiry will not delete them while the branch exists.

**What the gate does not check.** The events table is written directly (its checks still run afterwards). Rows that
are wrong in a way the rules cannot see (a price that became too small, a status that changed meaning) are not
caught. Finance's corrections are applied by a later step, after the publish. See `decisions/` and `improvement.md`.

## Change log

| Date | Change | Why |
|---|---|---|
| 2026-12-15 | First version (commit da9976b), written before any drill | Required before the drills |
| 2026-12-16 | `status.py` reports a missing table instead of failing; section 1 explains the persistent STARTED line | Rehearsal 05A-1: the first command of the runbook crashed on a fresh dataset |
| 2026-12-16 | Orphan listing uses `maintain_tables.py --list-only` (new option); `--apply` also rewrites manifests | Rehearsal 05A-1: the listing command committed a new snapshot |
| 2026-12-16 | Section 3 states what the footer check cannot see; new section 4 row for the price check | Rehearsal 05A-2: a re-sent export with prices times 100 passed every check |
| 2026-12-16 | Section 7: compact `run_ledger` and `reconciliation` every few runs | They collect tiny files (536 and 204). Tested as a cause of the slower month run: it was not (same tasks, no faster) |
| 2026-12-16 | New section 8: the gate refused to publish the order lines; sections 3 and 4 point to it | Check-before-publish gate built after the 05A-2 rehearsal (`improvement.md`) |
