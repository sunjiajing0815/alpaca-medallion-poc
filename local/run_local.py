"""Run the whole medallion locally, on plain PySpark, with no Databricks.

The Lakeflow decorators only exist inside a pipeline, so this runner rebuilds
the same DAG by calling the same functions from src/common/transforms.py
directly:

    landing NDJSON -> bronze parquet -> silver parquet -> gold parquet

If the numbers are right here they are right in the pipeline, because it is
literally the same code -- the pipeline files add decorators and nothing else.
Use this to iterate on logic in seconds instead of waiting on a cloud update.

    python local/run_local.py --generate --show
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import transforms as tr  # noqa: E402
from common.config import load_policy  # noqa: E402


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("alpaca-medallion-local")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_landing(spark: SparkSession, root: Path, dataset: str):
    """Batch stand-in for Auto Loader: same files, same all-strings schema."""
    path = root / dataset
    if not path.exists():
        return None
    df = spark.read.option("multiLine", "false").json(str(path / "*" / "*.json"))
    # Auto Loader with inferColumnTypes=false gives strings; match that exactly
    # so a cast bug can't hide behind a friendlier local schema.
    df = df.select([F.col(c).cast("string").alias(c) for c in df.columns])
    return tr.add_ingest_metadata(df, "alpaca")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--landing", default="/tmp/alpaca_landing")
    parser.add_argument("--out", default="/tmp/alpaca_lakehouse")
    parser.add_argument("--generate", action="store_true", help="Regenerate mock landing data first.")
    parser.add_argument("--show", action="store_true", help="Print the gold tables.")
    args = parser.parse_args()

    landing = Path(args.landing)
    out = Path(args.out)

    if args.generate:
        sys.path.insert(0, str(REPO / "local"))
        import mock_alpaca

        if landing.exists():
            shutil.rmtree(landing)
        print("[mock]", mock_alpaca.render(landing))

    if out.exists():
        shutil.rmtree(out)

    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    policy = load_policy()

    # ---------------------------------------------------------------- bronze
    bronze = {name: read_landing(spark, landing, name) for name in ("account", "positions", "orders", "bars")}
    for name, df in bronze.items():
        if df is None:
            print(f"[bronze] {name}: no files")
            continue
        df.write.mode("overwrite").parquet(str(out / f"bronze_{name}"))
        print(f"[bronze] {name}: {df.count()} rows")

    # ---------------------------------------------------------------- silver
    s_account = tr.silver_account(bronze["account"])
    s_positions = tr.silver_positions(bronze["positions"])
    s_orders = tr.silver_orders(bronze["orders"]) if bronze["orders"] is not None else None
    s_bars = tr.silver_bars(bronze["bars"]) if bronze["bars"] is not None else None
    s_targets = tr.silver_targets(policy, spark)

    for name, df in (
        ("silver_account", s_account),
        ("silver_positions", s_positions),
        ("silver_orders", s_orders),
        ("silver_bars", s_bars),
        ("silver_target_weights", s_targets),
    ):
        if df is None:
            continue
        df.write.mode("overwrite").parquet(str(out / name))
        print(f"[silver] {name}: {df.count()} rows")

    # Re-read from disk so gold works off materialized tables, exactly as the
    # pipeline does -- this is what catches a transform that only works because
    # of a lazy plan.
    s_account = spark.read.parquet(str(out / "silver_account"))
    s_positions = spark.read.parquet(str(out / "silver_positions"))
    s_targets = spark.read.parquet(str(out / "silver_target_weights"))
    s_orders = spark.read.parquet(str(out / "silver_orders")) if s_orders is not None else None

    # ------------------------------------------------------------------ gold
    g_hourly = tr.gold_portfolio_hourly(s_account)
    g_alloc = tr.gold_allocation(s_positions, s_account, s_targets)
    g_latest = tr.gold_allocation_latest(g_alloc)
    g_realized = tr.gold_realized_pnl(s_orders, s_positions) if s_orders is not None else None
    g_weekly = tr.gold_weekly_summary(g_hourly, g_alloc, g_realized, inception_equity=100_000.0)

    for name, df in (
        ("gold_portfolio_hourly", g_hourly),
        ("gold_allocation", g_alloc),
        ("gold_allocation_latest", g_latest),
        ("gold_realized_pnl", g_realized),
        ("gold_weekly_summary", g_weekly),
    ):
        if df is None:
            continue
        df.write.mode("overwrite").parquet(str(out / name))
        print(f"[gold] {name}: {df.count()} rows")

    if args.show:
        print("\n=== gold_allocation_latest ===")
        g_latest.select(
            "display_symbol", "weight_pct", "target_pct", "band_floor_pct",
            "band_ceiling_pct", "drift_pp", "band_status",
        ).show(20, truncate=False)

        print("=== gold_weekly_summary (last 4 weeks) ===")
        g_weekly.select(
            "week_no", "week_end", "equity_close", "wow_abs", "wow_pct",
            "since_inception_abs", "since_inception_pct", "invested_pct",
            "cash_pct", "in_band_count", "target_count", "in_band_prev_week",
            "realized_pnl_cumulative",
        ).orderBy(F.col("week_no").desc()).show(4, truncate=False)

    spark.stop()
    print(f"\nDone. Parquet tables under {out}")


if __name__ == "__main__":
    main()
