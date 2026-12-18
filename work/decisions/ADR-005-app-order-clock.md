# ADR-005: Correct the app orders' clock one order at a time, from each order's own purchase event

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Zaydan

## Context

For every order placed in the app from 1 March 2025 to 30 April 2026, the recorded order time is one hour later than the time of the same order's purchase event in the clickstream (`data_findings.md`, F-02). The median gap between an order and its purchase event is 48 seconds over all orders (three quarters of which are unaffected), and 3,640 seconds for the affected app orders; web and WhatsApp orders are never affected.

- **Scale:** 724,621 orders, 1,274,179 order lines. All 2,894,210 orders have at least one purchase event (5,109,890 purchase events in all, so some orders have several; the rule uses the earliest), and no purchase event is without an order.
- **Why it matters:** promotions run for two hours (flash sales) or a day. For the 43 promotions in the affected period, the orders counted in the promotion window are 19.6% too low on average as recorded (median 20.2%, worst 22.6%), and net revenue 19.9% too low on average and up to 36.1% (`impact_history.txt`, section F). 34,420 lines fall on a different calendar day.
- **Unknown:** why the offset exists and why it stopped. By corrected order time the affected orders run from 1 March 2025 to 30 April 2026 and stop cleanly; the 42 shifted orders that the profile counts in May 2026 are 30 April orders recorded after midnight (by recorded time).

## Decision

For each order, measure how many whole hours its recorded time is later than its first purchase event (the gap in seconds divided by 3,600, rounded down, never below zero) and remove that many hours. Keep the recorded time (`order_ts_recorded`) and the hours removed (`order_ts_shift_hours`) on every line.

## Alternatives considered

### Alternative A: take off one hour for every app order between two fixed dates

- **How it would work:** `channel = 'app'` and recorded time between 1 March 2025 and 30 April 2026, minus one hour.
- **Why it is attractive:** simple, and visible in one line of code.
- **Why rejected:** it hard-codes the start and end dates, which I know only from this history, and the cut-off would need an exact time of day, not just a date: an order placed late on 30 April is recorded in May, so a rule written on recorded time would need care at both ends. A future change (a second offset period, or the offset coming back) would also need a code edit that nobody would notice was needed.

### Alternative B: leave the recorded times and document the error

- **How it would work:** load times as exported; explain the promotion error in a note.
- **Why it is attractive:** nothing is changed in the data.
- **Why rejected (measured):** every flash promotion in the period would be misread by about a fifth of its orders. The error is not a rounding detail; it is the main number Adwoa's report is for.

### Alternative C: use the purchase event's time as the order time

- **How it would work:** replace the order time by the clickstream's time for all orders.
- **Why it is attractive:** one independent clock, no threshold.
- **Why rejected:** it would move every order, including the three quarters that are already right, by about 48 seconds, and tie the order table to the clickstream being complete. This is a design argument; it was not run.

## Consequences

- **What this buys:** the correction needs no dates and no channel list. It would also catch the same fault on any other channel or period, and the checks report how many lines were corrected and in which date range (1,274,179 lines, 2025-03-01 to 2026-04-30). The original time stays on the line, so the correction can be audited or undone.
- **What this costs:** each run joins order lines to the first purchase time of each order; the order-line step took 56.8 to 68.4 s in four earlier monthly-layout rebuilds on 15 Dec. In the 18 Dec final-pipeline rebuilds it took 95.4 s cold and 103.4, 90.5, and 89.8 s warm. Those are timings for the whole order-line step, including the gate in the final pipeline. See the [full-rebuild logs](../runtime_report.md#18-dec-full-rebuild-results). Only whole hours are removed, so a real delay inside the hour stays as recorded. An order with no purchase event keeps its recorded time (none exists in this history).
- **What it costs the client if I am wrong:** if the extra hour is real (an order that genuinely happened an hour after the purchase event), promotions would be shifted one hour early instead of one hour late. The 48-second median gap over all orders, three quarters of which are unaffected, makes that unlikely, but the cause has not been confirmed by whoever runs the app.
- **What would make me revisit this:** a gap that is not a whole number of hours (the correction would no longer be exact); orders with no purchase event; the owner of the app confirming the clock setting.

## What this survives

- Re-running: the month re-runs give the same rows each time, and the reconciliation reports the same count of corrected lines.
- A different history: the rule reads the gap, not the dates, so a second hour-offset period would be corrected too, as long as the offset is a whole number of hours.
- It does not survive an offset that is a fraction of an hour, or purchase events missing for the affected orders.
- **At 3× today's volume:** the step joins each app order line to its order's first purchase time; it grows with order volume like the rest of the rebuild (the 3× run in ADR-001 completed with the check passing; the step was not timed separately).
- **Next obvious requirement:** a second change of app version or gateway. A whole-hour gap is corrected without a code change; anything else stops the run for a person (owner: the app team to explain it, Zaydan to adjust the rule, **[Assumption]** 1 day).
