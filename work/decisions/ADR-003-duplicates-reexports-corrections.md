# ADR-003: Keep the earliest event and the latest order export; apply Finance's corrections in the table, with both versions kept

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zaydan
- **Who did the work, and how long:** Zaydan decided and owns this; Claude (an AI assistant) ran measurements and drafted text under Zaydan's direction, and Zaydan adopted it (see Status). Elapsed: 14 to 16 December 2026 for the whole lab (first and last commits); working hours were not logged.

## Context

The raw exports repeat themselves in three ways, and Finance has sent a list of corrections (`data_findings.md`, F-01, F-06, F-10, F-12).

- **Clickstream events:** a re-sent file, `ingest_date=2026-02-16/part-00001-resend.parquet`, repeats 429,495 events of 9–13 February 2026. Every repeated id appears exactly twice and every repeated row also exists in the original files.
- **Order lines:** November 2025 appears in two exports (dated 2025-12-02 and 2026-01-05): 220,811 lines, the same line in both, with a different status on 31,012 of them and nothing else different.
- **Finance corrections:** 1,891 rows for 1,889 distinct lines. Two are exact repeats, five refer to lines that do not exist, and 1,884 correct a discount of zero on app lines of the 17 March 2026 promotion (FS2603A).
- **The constraint:** every raw row must be reconciled, and each excluded row needs a reason. The corrections must be shown before and after.

## Decision

- For a repeated event id, keep the copy that arrived first (folder date, then file name, then position in the file) and reject the others as `duplicate_event_id`.
- For a repeated order line (same order and line number), keep the line from the latest export (`exported_at`, then export date, then file name) and reject the others as `superseded_by_later_export`.
- Remove exact repeats from Finance's list, apply each correction to the order line's `discount_ghs`, keep the exported value in `discount_recorded_ghs`, and tag the table version before and after the first application.

## Alternatives considered

### Alternative A: load everything and deduplicate when reading

- **How it would work:** keep every copy and have each query pick one.
- **Why it is attractive:** nothing is thrown away at load time.
- **Why rejected (measured):** every reader must remember the rule. Black Friday 2025 net revenue is GHS 17,905,779 with the latest export, and GHS 36,857,524 (+105.8%) if both exports are kept; the repeated events double daily traffic for 10, 11 and 12 February (+99.8%, +100.0%, +99.9%).

### Alternative B: keep the first export of an order line

- **How it would work:** mirror the event rule for orders.
- **Why it is attractive:** one rule for both sources.
- **Why rejected (measured):** the first export has not yet seen later status changes. Black Friday 2025 would read GHS 18,951,745 (+5.8%). Across the whole of November, 2,889 lines that were pending in the first export became cancelled or returned in the later one (that count is for all 220,811 lines, not Black Friday's alone).

### Alternative C: drop the re-sent file by name

- **How it would work:** exclude any file with "resend" in its name.
- **Why it is attractive:** trivial to write and fast.
- **Why rejected:** it depends on a naming habit nobody promised, and it would silently drop real events if a re-sent file ever held rows that are not elsewhere. The id-based rule keeps those. (Not tested; a design argument.)

### Alternative D: overwrite the discount with Finance's value and keep no history

- **How it would work:** update the rows in place, or correct them in the export before loading.
- **Why it is attractive:** one value per line, no extra column.
- **Why rejected:** Finance needs a before and after, and a correction that cannot be undone cannot be checked. Iceberg keeps both table versions, and tagged versions are meant to survive the snapshot clean-up (by design; not yet demonstrated, see below).

## Consequences

- **What this buys:** each rule is stated once and holds for any future month; every excluded row is listed with a reason (429,495 events and 583 out-of-window events; 220,811 order lines; 2 repeats and 5 unmatched correction rows). Reconciliation checks show 0 raw rows missing from both the curated table and the rejects list, for events and for order lines, and 0 curated lines whose discount differs from Finance's correction.
- **What this costs:** the event rule needs a narrow pass over the ids of all 107.9 M events before the write (ADR-004 records what the pass costs: the single narrow pass that replaced two wide scans cut the events-only job from 755 s to 578 s in the tuning runs). "Latest export wins" is a rule I chose, not one Finance stated.
- **What it costs the client if I am wrong:** if Finance ever re-exports a month with older data, the later file would silently replace newer facts. The export timestamp is kept on every line (`exported_at`, `source_export_date`), so the case can be found afterwards.
- **What would make me revisit this:** an export whose `exported_at` goes backwards for a line already loaded; a re-sent file that carries events absent from the originals; Finance defining which export is authoritative.

## What this survives

- **Not survived without work: a new order status.** A status the code has not seen (for example a refund state) would load as written and, because revenue counts only the statuses listed in the configuration, be left out of revenue with no check raising it. Backlog: a check that fails on an unknown status (owner Zaydan, **[Assumption]** half a day).
- **At 3× today's volume:** keeping the latest export per order line is a keyed merge and grows with volume like the rest of the rebuild (inside the 3× estimate in ADR-001, not separately measured).
- Running again: a month rebuilt twice gives the same row counts (4,419,701 events and 209,168 order lines for February 2026, each run, at scale 1.0; 8,859,452 and 419,534 at scale 2.0).
- Once Finance's list has been applied, a rebuild or a month re-run applies the corrections in the same write as the order lines, so there is no moment when a rebuilt month lacks them. The correction step then has nothing left to offer: `[apply_corrections] ... rows=0` in `run_v1-full-rebuild-clean-run1` (a full rebuild made after the first application), and "lines whose discount differs from Finance's correction: 0" in the checks of every run since.
- Reading both versions: the two tags `finance_corrections_before` and `finance_corrections_after` can be queried by time travel. On FS2603A they show discount GHS 330,590.75 before and 678,173.26 after, and net revenue GHS 2,574,131 before and 2,267,005 after (`impact_history.txt`, section E). The maintenance job never expires a tagged snapshot (its report counts snapshots "not tagged"); I have not yet stored a run in which an aggressive clean-up was tried against the tags, so that protection is by design, not demonstrated.
- Why a line was corrected: since the mid-lab change every corrected line carries Finance's reason in `correction_reason` (1,884 lines on the full history, set by one merge without a rebuild; a check asserts it on every run). The table as it was before that change stays readable by time travel to the tag `midlab_before` (`midlab_history_run1.txt`).
