"""Check before publish: the order lines are written to a side branch, audited there, and only then
made visible to readers.

Why this exists. The reconciliation checks in checks.py run after the tables are written, so a bad
write has already been seen by anyone who reads the table. Drill 05A-2 showed it: an export with
the same column names and types but prices 100 times larger passed every layout check and, once
written, moved August's net revenue from GHS 6.8 M to GHS 697 M with nothing failing. Here the
rules run on the staged rows first, and ``main`` (the branch readers use) is untouched until they pass.

Mechanism (Iceberg branches, the write-audit-publish pattern):

1. ``ALTER TABLE ... CREATE OR REPLACE BRANCH audit`` starts a branch at the current ``main`` snapshot.
2. The overwrite is written to ``<table>.branch_audit``. Not with ``.option("branch", ...)`` on
   ``writeTo``: the probe in ``work/profiling/probe_iceberg_branch_write.py`` showed that form writes to
   ``main`` without complaint.
3. The audit rules run on the branch, scoped to the rows this run replaced.
4. All rules pass: ``fast_forward('main', 'audit')`` moves the ``main`` pointer to the audited snapshot
   (no new commit, no data rewritten) and the branch is dropped. Any rule fails: ``GateFailed`` is
   raised, ``main`` is unchanged, and the staged result stays on the ``audit`` branch for inspection
   until the next run replaces it or someone drops it (runbooks/recovery.md, section 8).

The rules are the value-level rules of the order lines. checks.py uses the same function for its own
after-the-fact check, so a rule is defined once.
"""

from __future__ import annotations

from dataclasses import dataclass

from config import Settings
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

BRANCH = "audit"
KEY = ["order_id", "line_no"]


class GateFailed(RuntimeError):
    pass


@dataclass(frozen=True)
class RuleCounts:
    rows: int
    duplicate_keys: int
    broken_rows: int  # a null required column, quantity <= 0, or a discount outside 0..line total
    above_list_price: int  # unit price above the catalogue list price: a changed unit or currency

    def problems(self, rows_before: int | None = None) -> list[str]:
        found = []
        if rows_before and self.rows == 0:
            found.append(f"the scope would be left empty (it holds {rows_before} lines now)")
        if self.duplicate_keys:
            found.append(f"{self.duplicate_keys} (order_id, line_no) keys appear more than once")
        if self.broken_rows:
            found.append(f"{self.broken_rows} rows break a required-column or value rule")
        if self.above_list_price:
            found.append(
                f"{self.above_list_price} lines are priced above the catalogue list price (a changed unit or currency?)"
            )
        return found


def order_line_rule_counts(spark: SparkSession, cfg: Settings, rows: DataFrame) -> RuleCounts:
    """The value-level rules over ``rows`` (the order lines in scope). One pass for the row rules, one for keys."""
    products = F.broadcast(spark.table(cfg.table("products")).select("product_id", "list_price_ghs"))
    broken = (
        F.col("order_id").isNull()
        | F.col("order_ts").isNull()
        | F.col("customer_id").isNull()
        | F.col("category").isNull()
        | (F.col("quantity") <= 0)
        | (F.col("discount_ghs") < 0)
        | (F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"))
    )
    above = F.coalesce(F.col("unit_price_ghs") > F.col("list_price_ghs"), F.lit(False))
    one = (
        rows.join(products, "product_id", "left")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.when(broken, 1).otherwise(0)).alias("broken"),
            F.sum(F.when(above, 1).otherwise(0)).alias("above"),
        )
        .first()
    )
    dups = rows.groupBy(*KEY).count().filter(F.col("count") > 1).count()
    return RuleCounts(int(one["rows"]), dups, int(one["broken"] or 0), int(one["above"] or 0))


def write_checked(
    spark: SparkSession, cfg: Settings, df: DataFrame, cond, rows_before: int | None, **options
) -> RuleCounts:
    """Replace the rows matching ``cond`` in order_lines with ``df``, publishing only if the audit passes."""
    table = cfg.table("order_lines")
    spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE BRANCH {BRANCH}")
    writer = df.writeTo(f"{table}.branch_{BRANCH}")
    for key, value in options.items():
        writer = writer.option(key, value)
    writer.overwrite(cond)

    staged = spark.read.option("branch", BRANCH).table(table).filter(cond)
    counts = order_line_rule_counts(spark, cfg, staged)
    found = counts.problems(rows_before)
    print(
        f"  gate: {counts.rows:,} staged lines; duplicate keys {counts.duplicate_keys}; "
        f"broken rows {counts.broken_rows}; above list price {counts.above_list_price}",
        flush=True,
    )
    if found:
        raise GateFailed(
            "not published, order_lines is unchanged: "
            + "; ".join(found)
            + f". The staged result is on branch '{BRANCH}' (SELECT ... FROM {table}.branch_{BRANCH})."
        )
    spark.sql(f"CALL {cfg.catalog}.system.fast_forward('{cfg.namespace}.order_lines', 'main', '{BRANCH}')")
    spark.sql(f"ALTER TABLE {table} DROP BRANCH {BRANCH}")
    return counts


def pending_branch(spark: SparkSession, cfg: Settings) -> int | None:
    """Snapshot id of a staged result that was never published (left by a run the gate stopped), else None."""
    table = cfg.table("order_lines")
    if not spark.catalog.tableExists(table):
        return None
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = '{BRANCH}'").first()
    return row[0] if row else None
