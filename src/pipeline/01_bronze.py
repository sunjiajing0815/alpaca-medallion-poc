"""Bronze: land the raw Alpaca payloads as streaming tables, unmodified.

Auto Loader reads the NDJSON files the ingest task drops on the Volume. Every
field is kept as a string on purpose -- Alpaca returns numbers as strings, and
bronze is not the place to argue with the source. Casting happens in silver,
where a bad cast can be caught by an expectation instead of poisoning the
ingest.

Expectations here are the bare minimum needed to keep a corrupt file from
entering the lake at all. Anything subtler belongs in silver.
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp
from pyspark.sql import functions as F

sys.path.append(str(Path(__file__).resolve().parents[1]))

from common.config import settings  # noqa: E402


def _autoload(dataset: str):
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821 - `spark` is pipeline-provided
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation", settings.checkpoint(dataset))
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.maxFilesPerTrigger", 200)
        .load(settings.landing(dataset))
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
            F.lit("alpaca").alias("_source_system"),
        )
    )


@dp.table(
    name="bronze_account",
    comment="Raw /v2/account snapshots, one row per hourly run.",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
@dp.expect_or_drop("has_snapshot_ts", "snapshot_ts IS NOT NULL")
@dp.expect_or_drop("has_equity", "equity IS NOT NULL")
def bronze_account():
    return _autoload("account")


@dp.table(
    name="bronze_positions",
    comment="Raw /v2/positions snapshots, one row per symbol per run.",
    table_properties={"quality": "bronze"},
)
@dp.expect_or_drop("has_snapshot_ts", "snapshot_ts IS NOT NULL")
@dp.expect_or_drop("has_symbol", "symbol IS NOT NULL")
def bronze_positions():
    return _autoload("positions")


@dp.table(
    name="bronze_orders",
    comment="Raw /v2/orders (closed) with an overlapping lookback; silver de-dupes.",
    table_properties={"quality": "bronze"},
)
@dp.expect_or_drop("has_order_id", "id IS NOT NULL")
def bronze_orders():
    return _autoload("orders")


@dp.table(
    name="bronze_bars",
    comment="Raw hourly OHLCV bars for the target universe plus anything held.",
    table_properties={"quality": "bronze"},
)
@dp.expect_or_drop("has_bar_ts", "bar_ts IS NOT NULL")
@dp.expect_or_drop("has_symbol", "symbol IS NOT NULL")
def bronze_bars():
    return _autoload("bars")
