"""Readers for the raw exports. Raw files are only ever read here.

Every read uses an explicit schema (from schemas.py), never inference or
schema merging. ``_src_file`` carries each row's file path so a row can always
be traced back to the file that produced it; it is how the pipeline tells an
original file from a re-sent one, and how reconciliation counts per file.
"""

from __future__ import annotations

import glob

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import contracts
import schemas
from config import Settings


def _with_src(df: DataFrame) -> DataFrame:
    return df.withColumn("_src_file", F.col("_metadata.file_path"))


def _read_parquet(spark: SparkSession, spec, paths: list[str]) -> DataFrame:
    return _with_src(spark.read.schema(schemas.struct(spec)).parquet(*paths))


def clickstream_files(cfg: Settings, check_footers: bool = True) -> dict[str, list[str]]:
    """Clickstream files grouped by exporter. Folder naming picks the
    candidate group; the footer check confirms it (and raises on drift)."""
    legacy = sorted(glob.glob(f"{cfg.clickstream_dir}/year=*/month=*/*.parquet"))
    platform = sorted(glob.glob(f"{cfg.clickstream_dir}/ingest_date=*/*.parquet"))
    if check_footers:
        contracts.classify(legacy, {"legacy": schemas.signature(schemas.LEGACY_CLICK)})
        contracts.classify(platform, {"platform": schemas.signature(schemas.PLATFORM_CLICK)})
    return {"legacy": legacy, "platform": platform}


def read_clickstream(spark: SparkSession, cfg: Settings, check_footers: bool = True):
    files = clickstream_files(cfg, check_footers)
    return (_read_parquet(spark, schemas.LEGACY_CLICK, files["legacy"]),
            _read_parquet(spark, schemas.PLATFORM_CLICK, files["platform"]))


def order_files(cfg: Settings) -> dict[str, list[str]]:
    paths = sorted(glob.glob(f"{cfg.orders_dir}/export_date=*/*.parquet"))
    return contracts.classify(paths, {
        "legacy": schemas.signature(schemas.ORDERS_LEGACY),
        "platform": schemas.signature(schemas.ORDERS_PLATFORM)})


def read_orders(spark: SparkSession, cfg: Settings):
    files = order_files(cfg)
    return (_read_parquet(spark, schemas.ORDERS_LEGACY, files["legacy"]),
            _read_parquet(spark, schemas.ORDERS_PLATFORM, files["platform"]))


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
