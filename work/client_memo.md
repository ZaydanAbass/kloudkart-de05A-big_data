# Memo to Nana

**From:** Zaydan
**Date:** 16 December 2026 (rebuild timings updated 18 December)
**Subject:** What your promotions did, and why you do not need a cluster

## What I found

**The promotions.** We compared each of the 74 promotions with the same hours on the same weekday in ordinary nearby weeks. Every one sold more than its comparison; a typical one sold roughly 18 times the normal. Five Appliance flash sales led (about 60 to 180 times); Black Friday gained least (about 2 times). One wholesale customer buys 35% of all revenue and is more than half the money in five promotions, so those five results mostly show one buyer.

**Finance's corrections.** 1,884 order lines in the Fashion flash sale of 17 March 2026 were recorded with no discount. Finance's list gave it (GHS 347,583) and we applied it; each corrected line says why. Counted revenue for that sale falls by about GHS 307,000 (12%) to GHS 2.27 million, and its result moves from about 21 times normal to about 19.

**Two faults not on Finance's list, both fixed.** November 2025 orders were in the data twice (Black Friday 2025 would have read double, GHS 36.9 million). App orders carried a clock one hour late for 14 months, making revenue about 20% too low for 43 promotions.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| Do we need a group of machines (a "cluster")? | Answered: no | Measured at today's size, and at triple on a copy (timing report) |
| Rebuild the whole history in under 20 minutes | Met in all four runs on 18 Dec. Slowest was 19m 05s. | [Timing report](runtime_report.md#18-dec-full-rebuild-results) |
| Redo one month in under 3 minutes | Met in all three February runs on 16 Dec. Warm median was 2m 41s. | [Timing report](runtime_report.md#16-dec-february-2026-reprocess-results) |
| A result for each promotion | Done: 74 promotions | Data findings note |
| Finance's corrections applied and traceable | Done: 1,884 lines | Data findings note |
| A safeguard so a wrong delivery cannot reach Adwoa's numbers | Built: a load that breaks the rules is held back and the old numbers stay. Tested with prices 100 times too large | Improvement note |

## What I recommend

Do not buy or rent a cluster. Keep the history on the one machine we used, and have Adwoa read the new tidy tables instead of running her own program. Adwoa's program fails at about 2 to 3% of the history, and a bigger laptop would need an estimated 60 to 70 GB of memory to run it.

**Next steps.** Adwoa moves her report to the new tables (1 day); Finance settles the questions below (1 day); I time a month on your machine (half a day). If only one happens, the first.

**How sure we are.** High for today's size, measured on your real volume. Moderate for double and triple: both correct but over your targets, at about 28 and 49 minutes for the whole history and 3.4 and 4.5 for a month (double before our last speed-ups; triple on a copy of your data made three times larger).

**What would change my advice.** Growth past roughly one and a third times today's orders (about 6,300 a day instead of 4,800) while a month must still be redone in under 3 minutes. The next step then is one bigger machine, still not a cluster.

## What I could not stand behind

- Whether "pending" orders count as revenue (10 to 17% of recent monthly revenue): Finance holds this.
- Whether the wholesale customer belongs in promotion results: Finance and you.
- Why the app's clock ran late and that sale's discount was missing: the app team.
- Five refunds on Finance's list match no order here: Finance.
- Whether a month stays under 3 minutes on a slow day: an earlier configuration took 3m 46s to 6m 50s in three runs after a restart.
