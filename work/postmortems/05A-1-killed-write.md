# Post-mortem 05A-1: a job killed while writing a curated table (rehearsal)

- **Status:** Proposed (assistant draft, to be adopted by the owner, Zaydan)
- **Date of the event:** 2026-12-16
- **What this is:** a rehearsal I ran myself on a scratch copy of the development data, **before** the instructor's unannounced drill. It follows the drill's checklist so the runbook is tested. When the instructor's drill happens, a new post-mortem is written within a day. Nothing here touched the history tables, the dev tables or any raw file: the scratch dataset is `drill` (a copy of the dev raw files in `/tmp/kk_drill/drill`, tables in the `kk_drill` namespace).
- **Evidence:** `postmortems/evidence/drill_05A-1_*`; scripts in `work/drills/`.

## Summary

A job writing the events table was stopped with SIGKILL after its first new data file appeared and before it could commit. The table kept its previous snapshot and every row; a reader polling the committed state saw no change at any moment; three unreferenced data files were left on disk. Following the runbook, I read the state, finished the run, listed and removed the three orphans, and proved the table identical to before (48 month fingerprints). The runbook had three faults, found and fixed in this exercise.

## Timeline (UTC, 16 Dec; the kill was caused on purpose, so "detection" is by design)

| Time | Event |
|---|---|
| 10:37:14 to 10:43:39 | Baseline: full build of the `drill` dataset, all steps committed, all checks passed (380.7 s) |
| about 10:44 | State and per-month fingerprint recorded before the kill (`drill_05A-1_state_before.txt`, `..._fingerprint_before.txt`). `status.py` crashed (fault 1 below) and was fixed |
| 10:45:07 | A reader-view poller starts: it reads the table's newest metadata file twice a second. View: metadata v2, snapshot 4312117215589438488, 2,156,785 rows |
| 10:45:08 | The job `build_curated.py --dataset drill --steps events` starts; 24 data files in the events table |
| 10:47:29 | The ledger records the events step as STARTED |
| 10:48:05.676 | First new data file seen (26 files); 10:48:05.712 the job is killed with SIGKILL |
| 10:48:13 | 27 data files on disk: 3 new ones belong to no snapshot |
| after the kill | `status.py` shows the events step "STARTED, NEVER FINISHED" and the snapshot unchanged; the fingerprint is identical to before (48 months); the maintenance listing finds exactly the 3 files (their names carry the killed write's id) |
| 10:50:20 | Recovery: `build_curated.py --dataset drill --steps events,checks` (288.2 s): events 2,156,785 rows, all checks passed; fingerprint identical again |
| after recovery | `maintain_tables.py --list-only`: still 3 orphans, and no new snapshot. Then `--apply`: 3 removed; a later listing shows 0 |

## Impact on Nana's numbers

None here: it was a scratch copy. On the history the same event would have left the events table at its last committed snapshot. Anything reading it (for example Adwoa's promotion report) would have read the previous complete state, never part of the new one. The promotion table is built from events and order lines, so it would be out of date, not wrong, until the run is finished; the runbook tells the reader not to rely on it until then.

## How it was detected

By design, I caused it. In a real incident the signal is the one the runbook names: `status.py` prints a step that STARTED and never finished, and the job output stops mid-run. That line stays in the ledger after recovery (see "what the runbook got wrong").

## Whether a half-written result could have been seen (the checklist asks for proof)

No. Evidence: (1) the reader-view poll (`drill_05A-1_reader_view.txt`) holds one line: metadata v2, the same snapshot and 2,156,785 rows from 10:45:07 through the kill and the eight seconds after; (2) the table has no new snapshot after the kill; (3) the 48 per-month fingerprints (row count and a hash of every column) match those taken before. The poller was stopped by hand after the kill, so its "stopped" summary line is absent. This shows the committed state did not change; it does not show what a query engine does at the instant of the kill, because the poller reads the metadata files, as a query engine does at planning time.

## What the runbook got right

- The rule that tables never half-update held: a kill leaves unreferenced files, not a damaged table.
- Section 1 (read state, confirm nothing runs) before any repair, and section 2's order: prove the table intact, finish the run, then deal with orphans.
- Short-interval orphan listing worked on files younger than 24 hours, which Iceberg's own procedure refuses.

## What the runbook got wrong (and what I did about it)

1. **`status.py` crashed on a table that did not exist yet** (`promotion_performance` in a first build). The tool the runbook says to run first failed. Fixed: it prints "table does not exist yet" and carries on.
2. **The "list orphans" command was not read-only.** `maintain_tables.py` without `--apply` also compacts and rewrites manifests, which committed a new snapshot on the order-lines table during the incident, against the runbook's own rule "read first, change second". Fixed: a new `--list-only` option changes nothing; the runbook now uses it first. `--apply` also rewrites manifests (a new snapshot each time); the runbook now says so.
3. **The old "STARTED, NEVER FINISHED" line stays forever.** After the recovery the ledger still flags the killed run's step, because the recovery is a different run. The runbook now says the line is expected after recovery and what proves the recovery (fingerprint, checks, snapshots), not its absence.

## Contributing factors (not people)

- The pipeline commits a table once, at the end of its write, so a kill during the write wastes the whole write but cannot half-update it.
- Nothing cleans orphan files automatically; they wait for maintenance.
- The file-system catalog allows one writer: recovery must not start while anything runs.
- The first status check was never run against a fresh dataset before this rehearsal.

## Follow-up actions actually taken

- `status.py` fixed for missing tables (committed).
- `maintain_tables.py --list-only` added (committed); runbook step 4 changed to use it.
- Runbook updated (sections 1, 2 and a change log); the pre-drill version is in git at commit da9976b.

## Follow-up not done (listed so it is not mistaken for done)

- `maintain_tables.py` and `status.py` still rank snapshots by commit time, which is wrong after a rollback (found in an earlier rehearsal on dev). Not fixed.
- Not tried: a kill during the commit itself, a kill of the order-lines or corrections write, a kill on the history tables, and the instructor's own variant of the drill.
