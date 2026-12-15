"""Readers for the raw exports. Raw files are only ever read here.

Every read uses an explicit schema (from schemas.py), never inference or
schema merging. ``_src_file`` carries each row's file path so a row can always
be traced back to the file that produced it; it is how the pipeline tells an
original file from a re-sent one, and how reconciliation counts per file.
"""

from __future__ import annotations

import datetime as dt
import glob
import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import contracts
import schemas
from config import Settings


def _with_src(df: DataFrame, row_index: bool = False) -> DataFrame:
    """``_src_file``; with ``row_index`` also the row's position in its file, so a
    single row can be named exactly as (file, position)."""
    df = df.withColumn("_src_file", F.col("_metadata.file_path"))
    return df.withColumn("_row_index", F.col("_metadata.row_index")) if row_index else df


def _read_parquet(spark: SparkSession, spec, paths: list[str], row_index: bool = False) -> DataFrame:
    return _with_src(spark.read.schema(schemas.struct(spec)).parquet(*paths), row_index)


def month_bounds(month: str) -> tuple[dt.date, dt.date]:
    """'2026-02' -> (2026-02-01, 2026-03-01)."""
    y, m = (int(x) for x in month.split("-"))
    lo = dt.date(y, m, 1)
    return lo, dt.date(y + (m == 12), m % 12 + 1, 1)


def _folder_value(path: str, key: str) -> str:
    return re.search(rf"{key}=([0-9-]+)", path).group(1)


def clickstream_files(cfg: Settings, check_footers: bool = True,
                      month: str | None = None) -> dict[str, list[str]]:
    """Clickstream files grouped by exporter. Folder naming picks the
    candidate group; the footer check confirms it (and raises on drift).

    With ``month``, only the folders that can hold that month's events are
    listed: an event cannot arrive before it happens, and arrives at most
    ``max_arrival_lag_days`` later (checked after every run), so the platform
    folders dated month-start .. month-end + lag, and the legacy folders of the
    month and the one after it."""
    legacy = sorted(glob.glob(f"{cfg.clickstream_dir}/year=*/month=*/*.parquet"))
    platform = sorted(glob.glob(f"{cfg.clickstream_dir}/ingest_date=*/*.parquet"))
    if month:
        lo, hi = month_bounds(month)
        last = hi + dt.timedelta(days=cfg.max_arrival_lag_days)
        platform = [f for f in platform
                    if lo <= dt.date.fromisoformat(_folder_value(f, "ingest_date")) < last]
        wanted = {(lo.year, lo.month), (hi.year, hi.month)}
        legacy = [f for f in legacy
                  if (int(_folder_value(f, "year")), int(_folder_value(f, "month"))) in wanted]
    if check_footers:
        contracts.classify(legacy, {"legacy": schemas.signature(schemas.LEGACY_CLICK)})
        contracts.classify(platform, {"platform": schemas.signature(schemas.PLATFORM_CLICK)})
    return {"legacy": legacy, "platform": platform}


def read_clickstream(spark: SparkSession, cfg: Settings, check_footers: bool = True,
                     month: str | None = None):
    """(legacy, platform) DataFrames; either is None when no file is in scope."""
    files = clickstream_files(cfg, check_footers, month)
    return tuple(_read_parquet(spark, spec, files[k], row_index=True) if files[k] else None
                 for k, spec in (("legacy", schemas.LEGACY_CLICK), ("platform", schemas.PLATFORM_CLICK)))


def order_files(cfg: Settings, month: str | None = None) -> dict[str, list[str]]:
    """Order exports by layout. For one month, exports dated before the month
    starts cannot contain it, so they are not opened."""
    paths = sorted(glob.glob(f"{cfg.orders_dir}/export_date=*/*.parquet"))
    if month:
        lo, _ = month_bounds(month)
        paths = [f for f in paths if dt.date.fromisoformat(_folder_value(f, "export_date")) >= lo]
    return contracts.classify(paths, {
        "legacy": schemas.signature(schemas.ORDERS_LEGACY),
        "platform": schemas.signature(schemas.ORDERS_PLATFORM)})


def read_orders(spark: SparkSession, cfg: Settings, month: str | None = None):
    files = order_files(cfg, month)
    return tuple(_read_parquet(spark, spec, files[k]) if files.get(k) else None
                 for k, spec in (("legacy", schemas.ORDERS_LEGACY), ("platform", schemas.ORDERS_PLATFORM)))


def read_products(spark: SparkSession, cfg: Settings) -> DataFrame:
    contracts.classify([cfg.products_path], {"products": schemas.signature(schemas.PRODUCTS)})
    return _read_parquet(spark, schemas.PRODUCTS, [cfg.products_path])


def _read_csv(spark: SparkSession, schema, path: str) -> DataFrame:
    return _with_src(spark.read.schema(schema).option("header", True)
                     .option("mode", "PERMISSIVE")
                     .option("columnNameOfCorruptRecord", "_corrupt_record")
                     .csv(path))


def read_promotions(spark: SparkSession, cfg: Settings) -> DataFrame:
    return _read_csv(spark, schemas.PROMOTIONS_CSV, cfg.promotions_path)


def read_corrections(spark: SparkSession, cfg: Settings) -> DataFrame:
    return _read_csv(spark, schemas.CORRECTIONS_CSV, cfg.corrections_path)
