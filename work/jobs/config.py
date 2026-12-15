"""Single source of settings for every Kloud Kart batch job.

Rules this module enforces:

* No secret is read, stored or printed here. The Jupyter token and the cohort
  live in the container environment (from .env) and are never touched by job
  code. Only variables prefixed KK_ are read, so ``describe()`` cannot leak
  anything else.
* No path, catalog or table name is typed anywhere else. Jobs call
  ``Settings.from_env()`` and use its properties.
* Tuning values (partition counts, file sizes, thresholds) do NOT live here as
  guesses. They are added when a measurement justifies them, each with the
  ADR or runtime_report row that backs it.

Override any value with an environment variable, or with a CLI argument in the
job that calls ``Settings.from_env(dataset=...)``.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

# --- defaults: where the compose file mounts things inside the container -----
_DEFAULT_DATA_ROOT = "/home/jovyan/data"   # volume kk-data (raw exports, read-only)
_DEFAULT_DATASET = "history"               # "dev" is the small development copy
_DEFAULT_CATALOG = "lake"                  # defined in spark-defaults.conf
_DEFAULT_NAMESPACE = "kk"                  # Iceberg namespace for the real history

# --- facts about the data, each backed by a line in work/profiling/results ----
# History window the client asked for (two years). Rows outside it are not
# loaded; each one is listed in the rejects table with its reason.
_DEFAULT_HISTORY_START = "2024-10-01"
_DEFAULT_HISTORY_END = "2026-10-01"        # exclusive
# Longest gap between an event and the folder it landed in. Measured on the full
# history: 7 days (the re-sent file); ordinary late arrivals stop at 4 days.
# A single-month reprocess reads this many days of folders beyond the month, and
# the checks fail loudly if a run ever sees a longer lag.
_DEFAULT_MAX_ARRIVAL_LAG_DAYS = 7
# Lines of this many units or more are flagged, not dropped (one reseller buys
# 35% of gross revenue in such lines: profile_history.txt, section "lines").
_DEFAULT_BULK_MIN_QTY = 20
# Order statuses that count as revenue. Pending is included and reported
# separately; cancelled and returned are not (open question for Finance).
_DEFAULT_REVENUE_STATUSES = "delivered,pending"
# Promotion baseline: the same clock window on the same weekday, this many weeks
# before and after (symmetric, so steady growth cancels). 4 gives up to 8 days.
_DEFAULT_BASELINE_WEEKS = 4
# A day with fewer events than this fraction of the median day is "dark" (the
# storefront cut-over left 2025-07-12/13 almost empty) and is not a baseline.
_DEFAULT_DARK_DAY_FRACTION = 0.2
# The window analysts read by day: the last 90 days (lab brief, mid-lab change).
# evolve_order_lines.py re-lays-out the files of this window by day.
_DEFAULT_HOT_WINDOW_DAYS = 90

# Table maintenance (decisions to defend in an ADR; none is measured, all are
# the conservative choice):
# keep the newest N snapshots so a bad run can be rolled back, and nothing older
# than the age limit unless a tag protects it;
_DEFAULT_SNAPSHOT_RETAIN_LAST = 10
_DEFAULT_SNAPSHOT_MAX_AGE_DAYS = 7
# never delete an unreferenced file younger than this: it may belong to a write
# that is still running (Iceberg's own default is 3 days).
_DEFAULT_ORPHAN_MIN_AGE_HOURS = 72

@dataclass(frozen=True)
class Settings:
    data_root: str
    dataset: str
    catalog: str
    base_namespace: str
    history_start: str
    history_end: str
    max_arrival_lag_days: int
    bulk_min_qty: int
    revenue_statuses: tuple
    baseline_weeks: int
    dark_day_fraction: float
    hot_window_days: int
    snapshot_retain_last: int
    snapshot_max_age_days: int
    orphan_min_age_hours: int

    @classmethod
    def from_env(cls, dataset: str | None = None) -> "Settings":
        return cls(
            data_root=os.environ.get("KK_DATA_ROOT", _DEFAULT_DATA_ROOT),
            dataset=dataset or os.environ.get("KK_DATASET", _DEFAULT_DATASET),
            catalog=os.environ.get("KK_CATALOG", _DEFAULT_CATALOG),
            base_namespace=os.environ.get("KK_NAMESPACE", _DEFAULT_NAMESPACE),
            history_start=os.environ.get("KK_HISTORY_START", _DEFAULT_HISTORY_START),
            history_end=os.environ.get("KK_HISTORY_END", _DEFAULT_HISTORY_END),
            max_arrival_lag_days=int(os.environ.get(
                "KK_MAX_ARRIVAL_LAG_DAYS", _DEFAULT_MAX_ARRIVAL_LAG_DAYS)),
            bulk_min_qty=int(os.environ.get("KK_BULK_MIN_QTY", _DEFAULT_BULK_MIN_QTY)),
            revenue_statuses=tuple(os.environ.get(
                "KK_REVENUE_STATUSES", _DEFAULT_REVENUE_STATUSES).split(",")),
            baseline_weeks=int(os.environ.get("KK_BASELINE_WEEKS", _DEFAULT_BASELINE_WEEKS)),
            dark_day_fraction=float(os.environ.get("KK_DARK_DAY_FRACTION", _DEFAULT_DARK_DAY_FRACTION)),
            hot_window_days=int(os.environ.get("KK_HOT_WINDOW_DAYS", _DEFAULT_HOT_WINDOW_DAYS)),
            snapshot_retain_last=int(os.environ.get(
                "KK_SNAPSHOT_RETAIN_LAST", _DEFAULT_SNAPSHOT_RETAIN_LAST)),
            snapshot_max_age_days=int(os.environ.get(
                "KK_SNAPSHOT_MAX_AGE_DAYS", _DEFAULT_SNAPSHOT_MAX_AGE_DAYS)),
            orphan_min_age_hours=int(os.environ.get(
                "KK_ORPHAN_MIN_AGE_HOURS", _DEFAULT_ORPHAN_MIN_AGE_HOURS)),
        )

    # --- raw sources: evidence, never written to -----------------------------
    @property
    def raw_dir(self) -> str:
        return f"{self.data_root}/{self.dataset}"

    @property
    def clickstream_dir(self) -> str:
        return f"{self.raw_dir}/clickstream"

    @property
    def orders_dir(self) -> str:
        return f"{self.raw_dir}/orders"

    @property
    def products_path(self) -> str:
        return f"{self.raw_dir}/reference/products.parquet"

    @property
    def promotions_path(self) -> str:
        return f"{self.raw_dir}/reference/promotions.csv"

    @property
    def corrections_path(self) -> str:
        return f"{self.raw_dir}/corrections/finance_corrections.csv"

    # --- curated side: Iceberg tables in the lake catalog --------------------
    @property
    def namespace(self) -> str:
        """Each dataset gets its own namespace, so a run on the dev copy can
        never overwrite the real history's tables."""
        if self.dataset == _DEFAULT_DATASET:
            return self.base_namespace
        # characters that are not valid in a table name (the dot in scale-0.5) become _
        return f"{self.base_namespace}_{re.sub(r'[^0-9A-Za-z]+', '_', self.dataset)}"

    def table(self, name: str) -> str:
        """Fully qualified Iceberg table name, e.g. lake.kk.order_lines."""
        return f"{self.catalog}.{self.namespace}.{name}"

    def describe(self) -> str:
        return "\n".join(f"{k} = {v}" for k, v in (
            ("dataset", self.dataset), ("raw_dir", self.raw_dir),
            ("catalog", self.catalog), ("namespace", self.namespace),
            ("history", f"{self.history_start} .. {self.history_end} (exclusive)"),
            ("max_arrival_lag_days", self.max_arrival_lag_days),
            ("bulk_min_qty", self.bulk_min_qty),
            ("revenue_statuses", ",".join(self.revenue_statuses)),
            ("baseline_weeks", self.baseline_weeks),
            ("dark_day_fraction", self.dark_day_fraction),
            ("hot_window_days", self.hot_window_days),
            ("snapshot_retain_last", self.snapshot_retain_last),
            ("snapshot_max_age_days", self.snapshot_max_age_days),
            ("orphan_min_age_hours", self.orphan_min_age_hours)))


if __name__ == "__main__":
    print(Settings.from_env().describe())
