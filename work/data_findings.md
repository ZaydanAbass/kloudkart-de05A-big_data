# Data findings — Kloud Kart

Data: the two-year history export (1 Oct 2024 – 30 Sep 2026), generated with the lab's own generator at scale 1.0, read from the raw folders without changing them. Every figure below comes from a file in `work/profiling/results/` (named at the end of each finding) and can be reproduced with the commands in the last section.

## Summary

The history is usable, but four things in it would have moved a promotion number by about a fifth or more if nobody had checked: one month of orders was exported twice, app orders carry a clock that is one hour late for fourteen months, the two clickstream systems name the same actions differently, and one reseller buys 35% of all revenue. Each is corrected or flagged in the curated tables, and every raw row is accounted for: nothing is dropped without a reason, and the one check that would show a silent loss (raw rows absent from both the curated table and the rejects list) is zero for events and for order lines.

Ranked by what each would have done to a number the client reads:

1. November 2025 orders exported twice: Black Friday 2025 revenue would read +105.8% (GHS 36.9 M instead of 17.9 M).
2. App order times one hour late (Mar 2025 – Apr 2026): 43 promotions, orders in the window 19.6% too low on average (up to 22.6%), net revenue 19.9% too low on average and up to 36.1%.
3. Two names for the same clickstream actions: 43 of 74 promotions show zero views to a script that knows only the older names.
4. One reseller is 35.4% of net revenue; for some promotions it is more than half.
5. Pending orders are never updated: 10–17% of recent monthly revenue is pending; about 9.5% of it is expected not to survive (inference).

Counts that tie out are in the next section. Decisions that belong to Finance or to Nana and were assumed here are marked **[Assumption]** and listed under "Could not verify".

## Reconciliation

The reference reconciliation is in `impact_history.txt`. The [18 Dec final rebuilds](runtime_report.md#18-dec-full-rebuild-results) reproduced the event and order-line counts below and passed all checks.

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Clickstream events, raw (both exporters) | 107,923,388 | | legacy 35,338,244 + platform 72,585,144 |
| excluded: repeated event id | | −429,495 | the re-sent file `ingest_date=2026-02-16/part-00001-resend.parquet`; the earliest-arrived copy is kept |
| excluded: outside the two-year window | | −583 | 113 legacy events before 1 Oct 2024, 470 platform events after 30 Sep 2026 |
| Events, curated | 107,493,310 | −430,078 | raw rows absent from curated and not rejected: **0** |
| Order lines, raw (25 exports) | 5,310,290 | | |
| excluded: superseded by a later export | | −220,811 | November 2025 sits in two exports; the later export wins |
| Order lines, curated | 5,089,479 | −220,811 | raw keys in neither curated nor rejects: **0**; lines whose discount differs from Finance's correction: **0** |
| Finance corrections, rows in the file | 1,891 | | |
| excluded: exact repeats | | −2 | `duplicate_correction_row` |
| excluded: no matching order line | | −5 | `correction_without_order_line` (customer complaint refunds, GHS 1,136 in total) |
| Corrections applied to order lines | 1,884 | | extra discount GHS 347,582.51 |

Other facts that tie to the raw files: 4,104,608 delivered + 554,092 pending + 272,342 cancelled + 158,437 returned = 5,089,479 curated lines; no negative price, negative discount, non-positive quantity or discount above the line total; every order line's product exists in the catalogue.

## Findings, ranked by risk

### F-01: November 2025 orders exported twice — Severity: Critical

- **What it is:** the export dated 2025-12-02 and the export dated 2026-01-05 both contain every order line of November 2025. The two copies are the same line; only the status can differ.
- **How I detected it:** counted order lines present in more than one export (`profile_history.txt`, "order lines present in more than one export"), then compared each pair column by column.
- **Scale:** 220,811 lines (one whole month). 31,012 of the pairs differ, only in status; order time, discount and quantity never differ.
- **Effect on the client's number:** Black Friday 2025 (28 Nov) net revenue is GHS 17,905,779 counted once. Keeping both exports gives GHS 36,857,524 (**+105.8%**). Keeping only the first export gives GHS 18,951,745 (**+5.8%**), because, across the whole month, 2,889 lines that were pending in the first export became cancelled or returned in the later one (that count covers all 220,811 November lines, not only Black Friday's).
- **What I did about it:** for each order line the latest export wins (`flag_orders` in `normalise.py`); the superseded copies are written to the rejects table with the reason `superseded_by_later_export`. The rule holds for any month that is ever exported twice, not just this one.
- **Residual risk:** "latest export wins" is a rule I chose. It is right here because the later export only moved lines from pending to a final status. If Finance ever re-exports a month with older data, the rule would keep the older data; the exports carry `exported_at`, so the check would show it.
- Evidence: `impact_history.txt` (sections D), `profile_history.txt` (orders).

### F-02: App order times are one hour late — Severity: High

- **What it is:** for every order placed in the app between 1 Mar 2025 and 30 Apr 2026, the recorded order time is 61 minutes after the matching purchase event instead of about a minute. Web and WhatsApp orders are unaffected. The offset applies to orders placed from 1 Mar 2025 to 30 Apr 2026 and then stops. The profile also counts 42 shifted orders recorded in May 2026: they are 30 April orders whose recorded time slipped past midnight.
- **How I detected it:** matched every order to its own purchase event in the clickstream (all 2,894,210 orders have at least one; there are 5,109,890 purchase events in all, so some orders have several) and looked at the gap by channel and month (`profile_history.txt`, "shift").
- **Scale:** 724,621 orders, 1,274,179 order lines. 34,420 of those lines move to a different calendar day when the hour is removed.
- **Effect on the client's number:** every one of the 43 promotions in that period changes. Orders counted in the promotion window are on average **19.6% too low** as recorded (median 20.2%, worst 22.6%). Net revenue is **19.9% too low** on average and up to **36.1% too low** (FS2602A: GHS 0.24 M recorded against 0.38 M corrected; FS2506A 35.1%; FS2506B, the worst for orders: GHS 5.60 M against 8.05 M, 30.4%). The baseline windows carry the same offset, so part of the error cancels in the lift figure; I did not measure how much.
- **What I did about it:** the whole-hour offset is measured per order from its own purchase event and removed (`flag_orders`: floor of the gap in whole hours, never below zero). The recorded time is kept next to it as `order_ts_recorded` and the hours removed as `order_ts_shift_hours`, so the correction can be audited or undone. Orders with no purchase event keep their recorded time (none exist in this history; the checks do not count them, so a future one would pass unnoticed: backlog).
- **Residual risk:** the cause is unknown. **[Assumption]** a payment-gateway or app clock setting; only the whole-hour part is corrected, so any real delay inside the hour is left as recorded.
- Evidence: `impact_history.txt` (section F), `profile_history.txt` (shift).

### F-03: The two clickstream systems name the same actions differently — Severity: High

- **What it is:** the legacy exporter (to 12 Jul 2025) calls them `page_view` and `cart_add`; the platform exporter (from 13 Jul 2025) calls them `view` and `add_to_cart`. The other three names are shared. The two files also differ in types (price as decimal number against whole pesewas, local time against UTC, anonymous customer as empty against 0).
- **How I detected it:** counted event types per exporter (`profile_history.txt`, "events").
- **Scale:** 26.5 M legacy and 54.0 M platform views; 3.6 M and 7.4 M cart adds. A script that knows only the legacy names sees 32.9% of views and cart adds.
- **Effect on the client's number:** 43 of the 74 promotions (every one after the cut-over) show **zero views and zero cart adds** to such a script.
- **What I did about it:** each exporter is read with its own explicit schema (no inference) and mapped to one vocabulary (`events_legacy`, `events_platform`); a changed column in a future file stops the job loudly (`contracts.py`).
- **Residual risk:** a third spelling in a future export would be rejected by the event-type check (`unknown_event_type`) rather than counted; none occurs today.
- Evidence: `impact_history.txt` (section B).

### F-04: One reseller is 35.4% of revenue — Severity: High

- **What it is:** customer 100001 (written `C0100001` in the newer system) buys in lines of 20 units or more. It is the only customer with such lines.
- **How I detected it:** looked for lines with unusually high quantity and who buys them (`profile_history.txt`, "lines").
- **Scale:** 35,569 lines, 3.9 M units; 35.4% of gross and of net revenue.
- **Effect on the client's number:** for some promotions the reseller is more than half the revenue: FS2602A 56.6%, FS2605B 52.0% (GHS 9.09 M of 17.48 M), FS2411B 51.8%, FS2504A 51.6% and FS2510C 51.3% (five in all; the sixth, FS2604B, is 49.4%). A promotion's lift can then reflect one buyer's order rather than what shoppers did.
- **What I did about it:** kept, not removed. Lines of 20 units or more carry `is_bulk_line`, and the promotion table shows the bulk part of net revenue beside the total (`of_which_bulk_lines_ghs`) so a reader can see it and subtract it.
- **Residual risk:** **[Assumption]** the reseller stays in. Whether a promotion's performance should include a wholesale buyer is a question for Finance and Nana. The 20-unit threshold is a setting (`KK_BULK_MIN_QTY`).
- Evidence: `impact_history.txt` (section G).

### F-05: Pending orders never settle in the exports — Severity: High

- **What it is:** about 70% of lines in their first week at export time are `pending`, and a pending line is never updated by a later export (the one exception is the doubled November month, where 31,012 lines changed).
- **How I detected it:** status by the age of the order at export (`profile_history.txt`, "pending status by age"): no line older than 6 days is pending.
- **Scale:** 554,092 pending lines worth GHS 698.4 M net; 10.0–17.0% of net revenue in each of the last eight months.
- **Effect on the client's number:** revenue for a promotion near the end of a month is mostly pending (Black Friday 2024: GHS 10.4 M of 14.5 M). Of lines old enough to be settled (older than 14 days at export) 90.5% are delivered, 6.0% cancelled, 3.5% returned; the November pending lines resolved the same way (90.7 / 5.6 / 3.7%). **[Inference]** about 9.5% of pending value, roughly GHS 66 M over the history, would not stay revenue.
- **What I did about it:** pending counts as revenue and is shown separately (`of_which_pending_ghs`); cancelled and returned lines do not count.
- **Residual risk:** **[Assumption]** Finance's definition of revenue is unconfirmed. Month-end promotions are the most exposed.
- Evidence: `impact_history.txt` (section P), `profile_history.txt`.

### F-06: FS2603A discount missing on app orders — Severity: Medium

- **What it is:** the flash sale of 17 Mar 2026 records a discount of zero on its 1,884 app lines although the promotion code is present. Finance's corrections file lists exactly these lines.
- **How I detected it:** looked for lines with a promotion code and zero discount (`profile_history.txt`, "promo code present but discount zero") and compared them with the corrections file.
- **Scale:** 1,884 lines; GHS 347,582.51 of discount missing (delivered 307,125.81, returned 29,913.75, cancelled 10,542.95).
- **Effect on the client's number:** The discount recorded on FS2603A lines, 330,590.75, becomes 678,173.26. Net revenue in the promotion window falls from GHS 2,574,131 to 2,267,005 (**−11.9%**, delivered and pending lines only; cancelled and returned lines were never revenue).
- **What I did about it:** the corrected discount is applied once, in one visible commit, and the table versions before and after are tagged (`finance_corrections_before`, `finance_corrections_after`), so both states can be queried by time travel. The check "lines whose discount differs from Finance's correction" is zero.
- **Residual risk:** 1,873 of the 1,886 correction rows that match a line equal the promotion rate times the line total; 13 differ by exactly 0.005 and are applied as Finance wrote them. No other promotion shows this fault.
- **Promotion figures quoted in the client memo** (read from the published `promotion_performance` table; ratio = promotion net revenue / comparison-window net revenue): all 74 promotions sold more than their comparison; the median ratio is 17.68; FS2603A is 21.14 before the correction (2,574,131 / 121,781.11) and 18.62 after (2,267,005 / 121,781.11); the five highest ratios are Appliance flash sales (183.33, 173.26, 162.84, 133.51, 59.81), though the 18 Appliance flash sales as a group run from 16.91 to 183.33; Black Friday is lowest (2.01 in 2025, 2.58 in 2024).
- Evidence: `impact_history.txt` (section E), `profile_history_corrmismatch.txt`, `profiling/results/memo_figures_check_20261216.txt` (made by `profiling/memo_figures_check.py`).

### F-07: Platform cut-over left two nearly empty days — Severity: Medium

- **What it is:** 12 and 13 Jul 2025 hold 258 and 87 events against 120,000–230,000 on a normal day.
- **How I detected it:** events per day around the switch (`profile_history.txt`, "events per day around the platform cut-over").
- **Scale:** two days; three promotion comparison windows fall on them.
- **Effect on the client's number:** a comparison window with no traffic would make a promotion's lift look larger than it is.
- **What I did about it:** days with fewer than 20% of the median day are detected from the data and the windows on them are excluded, each with the reason `dark_day` in `promotion_windows`.
- **Residual risk:** the threshold (`KK_DARK_DAY_FRACTION`) is a setting; the two days have no other correct value.
- Evidence: `profile_history.txt` (events per day around the cut-over); `impact_history.txt` (section W: the three excluded windows are FS2506B +3 weeks, FS2507A +1 week and FS2506C +2 weeks).

### F-08: December and early January are not ordinary days — Severity: Medium

- **What it is:** orders per day average 5,596 on 1–24 December, 2,912 on 1–10 January and 3,890 on every other day.
- **How I detected it:** orders per day by calendar regime (`impact_history.txt`, section J).
- **Effect on the client's number:** comparing a December promotion with late-December days, or a January one with early-December days, measures the season, not the promotion.
- **What I did about it:** 70 candidate comparison windows from a different regime than their promotion are excluded (`different_seasonal_regime`); 495 are used. Every candidate window is listed with its reason in `promotion_windows`.
- **Residual risk:** the regime boundaries (1–24 Dec, 1–10 Jan) come from the order counts; **[Assumption]** nothing else comparable happens on other dates.
- Evidence: `impact_history.txt` (sections J and W: 495 windows used, 70 excluded as a different regime, 16 outside the history, 8 overlapping another promotion, 3 on dark days).

### F-09: Events arrive up to four days late — Severity: Medium (matters most for any live feed)

- **What it is:** a platform event can land in a folder dated up to four days after it happened, and the re-sent file is seven days late.
- **How I detected it:** days between an event and its folder (`profile_history.txt`, "lag"). Legacy folders are named by month and 158,061 events sit in a different month's folder.
- **Scale:** 13.3% of platform events arrive after the day they happened (62.9 M of 72.6 M arrive the same day); 2.4% two or more days late.
- **Effect on the client's number:** a daily figure computed the next morning misses about one event in seven.
- **What I did about it:** a month rebuild also reads the following seven days of folders; after each run the longest lag seen is checked against the limit (seen 4 days, limit 7) and the run fails if it is exceeded.
- **Residual risk:** the seven-day limit is the longest lag in this history, not a guarantee.

### F-10: A re-sent file doubles three days of traffic — Severity: Medium (four baselines exposed, none affected)

- **What it is:** `ingest_date=2026-02-16/part-00001-resend.parquet` repeats 429,495 events of 9–13 Feb 2026 whose originals are already loaded.
- **How I detected it:** counted event ids seen more than once (every one twice) and found that every repeated row also exists in the originals (`profile_history.txt`, "dups").
- **Scale:** 429,495 events; on 10, 11 and 12 Feb the repeats add 99.8%, 100.0% and 99.9% to the day's events.
- **Effect on the client's number:** daily traffic for those three days doubles if the file is loaded. No promotion *starts* in 8–14 Feb 2026, but four comparison windows (baselines for FS2601C, FS2602C, FS2601B and FS2602A) touch 10–12 Feb and are used, so loading the file would have doubled the traffic in those baselines and moved four lift figures. No curated number moves, only because the duplicate is removed.
- **What I did about it:** the earliest-arrived copy of an event id is kept; the later copies are rejected with the reason `duplicate_event_id`, whatever the file is called.
- **Residual risk:** none for this history; any future re-send is handled by the same rule. Evidence: `impact_history.txt` (section C).

### F-11: Two customer-id conventions — Severity: Low

- **What it is:** the legacy exporter writes the customer as a number and the empty customer as null; the platform exporter writes `C0000123` and uses 0 for anonymous. Order exports change from number to text at the export dated 2025-08-02. The reseller is `100001` in 11,145 lines and `C0100001` in 24,424 lines.
- **Scale:** 11.0 M legacy events with no customer, 22.7 M platform events with customer 0.
- **Effect on the client's number:** counting customers without converting would count the reseller twice and treat 0 and null as different.
- **What I did about it:** one text form (`C` + seven digits); zero and null both mean anonymous (`customer_key`); lines with a malformed id would be rejected (`malformed_customer_id`, none today).

### F-12: Defects in Finance's corrections list — Severity: Low

- **What it is:** 1,891 rows, 1,889 distinct lines: two exact repeats; five rows ("customer complaint refund", GHS 1,136 in total) for lines that do not exist; 13 rows differ from rate × total by exactly 0.005.
- **What I did about it:** repeats collapsed (listed as rejects); the five unmatched rows are kept in `finance_corrections` with `matched_line = false` and listed as rejects, not applied.
- **Residual risk:** the five refunds may belong to lines outside this history; only Finance can say.

### F-13: Events outside the two-year window — Severity: Low

- **What it is:** 113 legacy events dated before 1 Oct 2024 (only 10 of them sit in the folder `year=2024/month=09`) and 470 platform events just after 30 Sep 2026.
- **What I did about it:** excluded with the reason `outside_history_window`, so month totals at the edges are exact.

### F-14: Uneven raw files (affects processing time, not a number) — Severity: Low

- **What it is:** the clickstream is 9,199 tiny platform files (median 1,339 rows and 0.03 MB each) plus 30 large legacy files (median 1.55 M rows and 31.9 MB each, in one or two row groups). One product (10846) is 14.4% of all events; the top two are 25.9%.
- **Effect:** in the tuned full rebuild the scan stage that reads them (stage 30, 303 tasks) has a median task of 0.31 s and a slowest task of 25.0 s, a skew of 81×. **[Inference]** more machines would not shorten that stage, because each slow task is one large file with at most two row groups; this was not tested.
- Evidence: `file_shape_history.txt`, `stages_local-1797329433576.md` (the first cold tuned full rebuild) in `work/profiling/results/`.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| 10,773 order lines with price zero (code `FREEGIFT`, quantity 1) | Zero revenue looks like missing data | A free gift is a real sale at no charge; kept, and it adds units but no revenue |
| All search events have no product | A missing key on 6.8 M rows | A search is not about one product; the field is empty by design in both systems |
| Legacy timestamps carry no time zone | Could be local time | Ghana is on UTC all year; the median gap of 48 s between an order and its purchase event (over all orders, three quarters of which are unshifted) confirms it |
| Two exports contain November 2025 | Looks like a mistake in the data | It is a re-export; only the status differs. Handled as F-01 |
| Anonymous customer is empty in one system and 0 in the other | Looks like two different problems | Two spellings of the same thing (F-11) |
| 13 corrections differ from rate × total by 0.005 | Looks like a wrong correction | A rounding step on one line; Finance's figure is applied |
| 191 corrections sit on cancelled or returned lines | A discount on a sale that did not happen | The line was corrected like any other; it never counted as revenue, so no revenue figure moves |
| December orders per day are 44% above normal | Looks like duplicates | A real seasonal peak (F-08); no duplicate order line exists after the later export wins |
| 158,061 legacy events sit in the folder of a different month | Looks like misfiled data | Folders are named for when the file was written, not for the event (F-09); events are placed by their own time |
| No two promotions overlap each other | Looks like a missing check | The check ran and found none between promotions; it does exclude 8 comparison windows that overlap a promotion, and stays in place for future promotions |

## Could not verify

| Open point | Assumed here | Who can settle it | Why Nana cannot settle it, and what it costs |
|---|---|---|---|
| Whether pending orders ever become delivered, cancelled or returned | They resolve like older lines (about 9.5% do not stay revenue); pending is counted and shown separately | Finance | The exports never show a pending order's final state; it sits in Finance's ledger. One question; until answered, 10 to 17% of recent monthly revenue carries the caveat |
| Whether cancelled and returned lines count as revenue | They do not | Finance | An accounting rule, not a data fact. One question; the figures change by the value of those lines if the rule differs (not measured) |
| Whether the reseller belongs in promotion performance | Kept and flagged, not removed | Finance and Nana | A business decision. Until made, five promotions mostly show one buyer (F-04) |
| Why app order times are one hour late for fourteen months, and why it stopped after 30 April 2026 | A gateway or app clock setting; whole hours removed | Whoever runs the app and payment gateway | Only the app team can read its settings; the data shows the effect, not the cause. Until known, a recurrence is caught only if the gap is not a whole hour |
| Why FS2603A recorded no discount on the app | Faults in the promotion engine on the app only; Finance's list is correct | Finance and the app team | The cause is inside the promotion engine. Without it, another promotion could repeat the fault; the profiling query "promotion code present, discount zero" finds it after the fact |
| Whether the five unmatched complaint refunds belong to lines outside this history | They do; they are not applied | Finance | Only Finance can say which orders the refunds were meant for. Five lines; no figure changes |
| Whether the 7-day arrival limit holds for future files | It is the longest seen in this history | Whoever runs the exporters | A promise about the future. A later file would be placed by its own time but could change a figure already published |
| How much of the order-time error cancels in the lift figures | Part of it; not measured | Zaydan | Needs the lift run twice, with and without the hour correction: about half a day **[Assumption]**; not done, so no figure is claimed |
| Behaviour at three times today's volume | Measured on a tripled copy of the history: rebuild 48.7 minutes, month 4.5 minutes, both over the targets (note 1) | Whoever holds real data at that size | Real growth could differ from a copy (note 1) |

Note 1: the lab's generator stops at 2.0, so the copy was made by repeating the history with new order and event ids (`runtime_report.md`). It repeats existing customers, so it is not real 3× data. Repeating the run is cheap once real data of that size exists; the client would hold it.

## How to reproduce these figures

```
docker compose exec spark spark-submit /home/jovyan/work/profiling/profile_sources.py --dataset history
docker compose exec spark spark-submit /home/jovyan/work/profiling/impact.py --dataset history
```

Reports are written to `work/profiling/results/` (`profile_history*.txt`, `impact_history.txt`).
