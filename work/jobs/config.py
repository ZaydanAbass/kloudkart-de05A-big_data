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
from dataclasses import dataclass

# --- defaults: where the compose file mounts things inside the container -----
_DEFAULT_DATA_ROOT = "/home/jovyan/data"   # volume kk-data (raw exports, read-only)
_DEFAULT_DATASET = "history"               # "dev" is the small development copy
_DEFAULT_CATALOG = "lake"                  # defined in spark-defaults.conf
_DEFAULT_NAMESPACE = "kk"                  # Iceberg namespace for the real history


@dataclass(frozen=True)
class Settings:
    data_root: str
    dataset: str
    catalog: str
    base_namespace: str

    @classmethod
    def from_env(cls, dataset: str | None = None) -> "Settings":
        return cls(
            data_root=os.environ.get("KK_DATA_ROOT", _DEFAULT_DATA_ROOT),
            dataset=dataset or os.environ.get("KK_DATASET", _DEFAULT_DATASET),
            catalog=os.environ.get("KK_CATALOG", _DEFAULT_CATALOG),
            base_namespace=os.environ.get("KK_NAMESPACE", _DEFAULT_NAMESPACE),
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
        return f"{self.base_namespace}_{self.dataset}"

    def table(self, name: str) -> str:
        """Fully qualified Iceberg table name, e.g. lake.kk.order_lines."""
        return f"{self.catalog}.{self.namespace}.{name}"

    def describe(self) -> str:
        return "\n".join(f"{k} = {v}" for k, v in (
            ("dataset", self.dataset), ("raw_dir", self.raw_dir),
            ("catalog", self.catalog), ("namespace", self.namespace)))


if __name__ == "__main__":
    print(Settings.from_env().describe())
