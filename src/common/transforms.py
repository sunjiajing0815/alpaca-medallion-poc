"""Every medallion transformation, as pure DataFrame -> DataFrame functions.

Why this file exists: the Lakeflow pipeline modules (src/pipeline/*.py) can only
run inside a Databricks pipeline, so if the business logic lived there it could
never be unit-tested. Here the logic is plain PySpark. The pipeline files are
thin wrappers that read a source and hand it to one of these functions; the
local runner (local/run_local.py) calls exactly the same functions against
Parquet. One definition of "in band", tested once, used everywhere.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Alpaca returns every number as a JSON string. Money is kept as DECIMAL(20,6)
# rather than DOUBLE so weights sum cleanly and equity never drifts by cents.
MONEY = T.DecimalType(20, 6)
QTY = T.DecimalType(28, 10)
PCT = T.DecimalType(12, 6)


def _num(col: str, dtype=MONEY):
    return F.col(col).cast("string").cast(dtype)


def _ts(col: str):
    return F.to_timestamp(F.col(col))


# ---------------------------------------------------------------- bronze meta
def add_ingest_metadata(df: DataFrame, source: str) -> DataFrame:
    """Columns every bronze table carries, for lineage and replay."""
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_system", F.lit(source)
    )


# --------------------------------------------------------------------- silver
def silver_account(bronze: DataFrame) -> DataFrame:
    """One typed row per snapshot. Latest write per snapshot_ts wins."""
    typed = (
        bronze.select(
            _ts("snapshot_ts").alias("snapshot_ts"),
            F.col("id").cast("string").alias("account_id"),
            F.col("account_number").cast("string").alias("account_number"),
            F.col("status").cast("string").alias("status"),
            F.col("currency").cast("string").alias("currency"),
            _num("equity").alias("equity"),
            _num("last_equity").alias("last_equity"),
            _num("cash").alias("cash"),
            _num("buying_power").alias("buying_power"),
            _num("long_market_value").alias("long_market_value"),
            _num("short_market_value").alias("short_market_value"),
            _num("portfolio_value").alias("portfolio_value"),
            F.col("_ingested_at"),
        )
        .withColumn("snapshot_hour", F.date_trunc("hour", F.col("snapshot_ts")))
        .withColumn("snapshot_date", F.to_date("snapshot_ts"))
    )
    win = Window.partitionBy("snapshot_ts").orderBy(F.col("_ingested_at").desc())
    return (
        typed.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn(
            "position_market_value",
            F.coalesce(F.col("long_market_value"), F.lit(0).cast(MONEY))
            + F.coalesce(F.col("short_market_value"), F.lit(0).cast(MONEY)),
        )
    )


def silver_positions(bronze: DataFrame) -> DataFrame:
    """One typed row per (snapshot_ts, symbol)."""
    typed = bronze.select(
        _ts("snapshot_ts").alias("snapshot_ts"),
        F.col("symbol").cast("string").alias("symbol"),
        F.col("asset_class").cast("string").alias("asset_class"),
        F.col("exchange").cast("string").alias("exchange"),
        F.col("side").cast("string").alias("side"),
        _num("qty", QTY).alias("qty"),
        _num("avg_entry_price").alias("avg_entry_price"),
        _num("current_price").alias("current_price"),
        _num("lastday_price").alias("lastday_price"),
        _num("market_value").alias("market_value"),
        _num("cost_basis").alias("cost_basis"),
        _num("unrealized_pl").alias("unrealized_pl"),
        _num("unrealized_plpc", PCT).alias("unrealized_plpc"),
        _num("unrealized_intraday_pl").alias("unrealized_intraday_pl"),
        _num("change_today", PCT).alias("change_today"),
        F.col("_ingested_at"),
    ).withColumn("snapshot_hour", F.date_trunc("hour", F.col("snapshot_ts")))

    win = Window.partitionBy("snapshot_ts", "symbol").orderBy(F.col("_ingested_at").desc())
    return typed.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")


def silver_orders(bronze: DataFrame) -> DataFrame:
    """Filled orders only, de-duplicated on order id.

    The ingest window overlaps by design, so the same order arrives many times;
    the newest ``updated_at`` is authoritative.
    """
    typed = bronze.select(
        F.col("id").cast("string").alias("order_id"),
        F.col("client_order_id").cast("string").alias("client_order_id"),
        F.col("symbol").cast("string").alias("symbol"),
        F.col("side").cast("string").alias("side"),
        F.col("order_type").cast("string").alias("order_type"),
        F.col("status").cast("string").alias("status"),
        _num("filled_qty", QTY).alias("filled_qty"),
        _num("filled_avg_price").alias("filled_avg_price"),
        _ts("submitted_at").alias("submitted_at"),
        _ts("filled_at").alias("filled_at"),
        _ts("updated_at").alias("updated_at"),
        F.col("_ingested_at"),
    ).filter((F.col("status") == "filled") & (F.col("filled_qty") > 0))

    win = Window.partitionBy("order_id").orderBy(
        F.col("updated_at").desc_nulls_last(), F.col("_ingested_at").desc()
    )
    return (
        typed.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("notional", F.col("filled_qty") * F.col("filled_avg_price"))
        .withColumn("filled_date", F.to_date("filled_at"))
    )


def silver_bars(bronze: DataFrame) -> DataFrame:
    """One row per (symbol, timeframe, bar_ts). Late/duplicate bars collapse."""
    typed = bronze.select(
        F.col("symbol").cast("string").alias("symbol"),
        F.col("asset_class").cast("string").alias("asset_class"),
        F.col("timeframe").cast("string").alias("timeframe"),
        _ts("bar_ts").alias("bar_ts"),
        _num("open").alias("open"),
        _num("high").alias("high"),
        _num("low").alias("low"),
        _num("close").alias("close"),
        _num("volume", QTY).alias("volume"),
        F.col("trade_count").cast("long").alias("trade_count"),
        _num("vwap").alias("vwap"),
        F.col("_ingested_at"),
    )
    win = Window.partitionBy("symbol", "timeframe", "bar_ts").orderBy(F.col("_ingested_at").desc())
    return typed.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")


def silver_targets(policy: dict, spark) -> DataFrame:
    """conf/targets.json -> a table, with the band arithmetic resolved here.

    Bands are derived rather than hand-typed so a change to the policy can
    never leave a stale floor/ceiling behind:
        band_pp = max(min_band_pp, band_rel * target_pct)
    """
    p = policy["policy"]
    rows = [
        (
            t["symbol"],
            t.get("display_symbol", t["symbol"]),
            float(t["target_pct"]),
            t.get("asset_class"),
            t.get("sleeve"),
            p["version"],
        )
        for t in policy["targets"]
    ]
    schema = T.StructType(
        [
            T.StructField("symbol", T.StringType()),
            T.StructField("display_symbol", T.StringType()),
            T.StructField("target_pct", T.DoubleType()),
            T.StructField("asset_class", T.StringType()),
            T.StructField("sleeve", T.StringType()),
            T.StructField("policy_version", T.StringType()),
        ]
    )
    band_pp = F.greatest(
        F.lit(float(p["min_band_pp"])), F.col("target_pct") * F.lit(float(p["band_rel"]))
    )
    return (
        spark.createDataFrame(rows, schema)
        .withColumn("band_pp", band_pp.cast(PCT))
        .withColumn("band_floor_pct", (F.col("target_pct") - band_pp).cast(PCT))
        .withColumn("band_ceiling_pct", (F.col("target_pct") + band_pp).cast(PCT))
        .withColumn("target_pct", F.col("target_pct").cast(PCT))
        .withColumn("cash_target_pct", F.lit(float(p["cash_target_pct"])).cast(PCT))
    )


# ----------------------------------------------------------------------- gold
def gold_portfolio_hourly(account: DataFrame) -> DataFrame:
    """The equity curve: one row per hourly snapshot, with invested/cash split."""
    eq = F.col("equity")
    return (
        account.select(
            "snapshot_ts",
            "snapshot_hour",
            "snapshot_date",
            "account_id",
            "equity",
            "cash",
            "long_market_value",
            "short_market_value",
            "position_market_value",
            "buying_power",
        )
        .withColumn(
            "invested_pct",
            F.when(eq > 0, F.col("position_market_value") / eq * 100).cast(PCT),
        )
        .withColumn("cash_pct", F.when(eq > 0, F.col("cash") / eq * 100).cast(PCT))
        .withColumn(
            "equity_prev",
            F.lag("equity").over(Window.partitionBy("account_id").orderBy("snapshot_ts")),
        )
        .withColumn("equity_delta", (F.col("equity") - F.col("equity_prev")).cast(MONEY))
    )


def gold_allocation(positions: DataFrame, account: DataFrame, targets: DataFrame) -> DataFrame:
    """Current weight vs target vs band, for every snapshot.

    A target with no matching position must still appear (MU sitting at 0.0% in
    the reference card is the whole point of the check), so the grain is
    snapshot x target-universe, LEFT JOINed to positions -- not the other way
    round. Positions held outside the target list are unioned back in with a
    NULL target so nothing is silently dropped.
    """
    snaps = account.select("snapshot_ts", "snapshot_hour", "account_id", "equity").filter(
        F.col("equity") > 0
    )

    universe = snaps.crossJoin(F.broadcast(targets))
    held = positions.select(
        "snapshot_ts", "symbol", "asset_class", "qty", "market_value", "current_price",
        "avg_entry_price", "unrealized_pl", "unrealized_plpc",
    )

    joined = universe.withColumnRenamed("asset_class", "target_asset_class").join(
        held.withColumnRenamed("asset_class", "held_asset_class"),
        on=["snapshot_ts", "symbol"],
        how="left",
    )

    # Anything held that is not in the policy: same grain, empty target columns.
    off_policy = (
        held.join(F.broadcast(targets.select("symbol")), on="symbol", how="left_anti")
        .join(snaps, on="snapshot_ts", how="inner")
        .select(
            "snapshot_ts",
            "snapshot_hour",
            "account_id",
            "equity",
            "symbol",
            F.col("symbol").alias("display_symbol"),
            F.lit(None).cast(PCT).alias("target_pct"),
            F.col("asset_class"),
            F.lit(None).cast("string").alias("sleeve"),
            F.lit(None).cast("string").alias("policy_version"),
            F.lit(None).cast(PCT).alias("band_pp"),
            F.lit(None).cast(PCT).alias("band_floor_pct"),
            F.lit(None).cast(PCT).alias("band_ceiling_pct"),
            F.lit(None).cast(PCT).alias("cash_target_pct"),
            "qty",
            "market_value",
            "current_price",
            "avg_entry_price",
            "unrealized_pl",
            "unrealized_plpc",
        )
    )

    combined = joined.select(
        "snapshot_ts", "snapshot_hour", "account_id", "equity", "symbol", "display_symbol",
        "target_pct",
        F.coalesce(F.col("held_asset_class"), F.col("target_asset_class")).alias("asset_class"),
        "sleeve", "policy_version", "band_pp",
        "band_floor_pct", "band_ceiling_pct", "cash_target_pct", "qty", "market_value",
        "current_price", "avg_entry_price", "unrealized_pl", "unrealized_plpc",
    ).unionByName(off_policy)

    mv = F.coalesce(F.col("market_value"), F.lit(0).cast(MONEY))
    weight = (mv / F.col("equity") * 100).cast(PCT)

    return (
        combined.withColumn("market_value", mv)
        .withColumn("qty", F.coalesce(F.col("qty"), F.lit(0).cast(QTY)))
        .withColumn("weight_pct", weight)
        .withColumn("drift_pp", (F.col("weight_pct") - F.col("target_pct")).cast(PCT))
        .withColumn(
            "in_band",
            F.when(F.col("target_pct").isNull(), F.lit(None).cast("boolean")).otherwise(
                F.abs(F.col("drift_pp")) <= F.col("band_pp")
            ),
        )
        .withColumn(
            "band_status",
            F.when(F.col("target_pct").isNull(), F.lit("off_policy"))
            .when(F.col("in_band"), F.lit("in_band"))
            .when(F.col("drift_pp") < 0, F.lit("under"))
            .otherwise(F.lit("over")),
        )
    )


def gold_allocation_latest(allocation: DataFrame) -> DataFrame:
    """The most recent snapshot only - the table the allocation chart reads."""
    latest = F.max("snapshot_ts").over(Window.partitionBy())
    return (
        allocation.withColumn("_latest_ts", latest)
        .filter(F.col("snapshot_ts") == F.col("_latest_ts"))
        .drop("_latest_ts")
        .orderBy(F.col("drift_pp").asc_nulls_last())
    )


def gold_realized_pnl(orders: DataFrame, positions: DataFrame) -> DataFrame:
    """Realized PnL per sell fill, on an average-cost basis.

    Each sell is matched to the average entry price recorded in the most recent
    position snapshot *before* the fill. That is exactly the cost basis Alpaca
    itself was carrying at the moment of the sale, so no separate lot ledger is
    needed. Buys realize nothing and are excluded.
    """
    sells = orders.filter(F.lower(F.col("side")) == "sell")
    entries = positions.select(
        F.col("symbol").alias("p_symbol"),
        F.col("snapshot_ts").alias("p_snapshot_ts"),
        F.col("avg_entry_price").alias("p_avg_entry_price"),
    )

    cond = (
        (sells.symbol == entries.p_symbol)
        & (entries.p_snapshot_ts <= sells.filled_at)
    )
    ranked = sells.join(entries, cond, "left").withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("order_id").orderBy(F.col("p_snapshot_ts").desc_nulls_last())
        ),
    )
    return (
        ranked.filter(F.col("_rn") == 1)
        .withColumn("cost_basis_at_sale", (F.col("filled_qty") * F.col("p_avg_entry_price")).cast(MONEY))
        .withColumn("proceeds", (F.col("filled_qty") * F.col("filled_avg_price")).cast(MONEY))
        .withColumn("realized_pnl", (F.col("proceeds") - F.col("cost_basis_at_sale")).cast(MONEY))
        .select(
            "order_id", "symbol", "filled_at", "filled_date", "filled_qty",
            "filled_avg_price", F.col("p_avg_entry_price").alias("avg_entry_price"),
            "cost_basis_at_sale", "proceeds", "realized_pnl",
        )
    )


def gold_weekly_summary(
    portfolio_hourly: DataFrame,
    allocation: DataFrame,
    realized: DataFrame | None = None,
    inception_equity: float | None = None,
) -> DataFrame:
    """One row per trading week - the numbers on the summary card.

    "The week" closes at the last snapshot taken on or before Friday's close, so
    a run at 03:00 Saturday still reports Friday's figures. Week 1 is the first
    week with data, which makes ``week_no`` stable as history grows.
    """
    # "Since Day 0" is measured against the account's opening equity -- the very
    # first snapshot ever taken -- not against week 1's close, so the figure
    # stays comparable to the broker's own lifetime return.
    if inception_equity is None:
        first_row = (
            portfolio_hourly.orderBy("snapshot_ts").select("equity").limit(1).collect()
        )
        inception_equity = float(first_row[0]["equity"]) if first_row else 0.0

    weekly_key = F.date_trunc("week", F.col("snapshot_ts"))  # Monday-anchored
    base = portfolio_hourly.withColumn("week_start", F.to_date(weekly_key)).withColumn(
        "week_end", F.date_add(F.col("week_start"), 4)  # Friday
    )

    win_week = Window.partitionBy("week_start").orderBy(F.col("snapshot_ts").desc())
    close = (
        base.withColumn("_rn", F.row_number().over(win_week))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "week_start",
            "week_end",
            F.col("snapshot_ts").alias("close_snapshot_ts"),
            F.col("equity").alias("equity_close"),
            F.col("cash").alias("cash_close"),
            F.col("position_market_value").alias("invested_close"),
            F.col("invested_pct"),
            F.col("cash_pct"),
        )
    )

    band = (
        allocation.filter(F.col("target_pct").isNotNull())
        .join(close.select(F.col("close_snapshot_ts").alias("snapshot_ts"), "week_start"),
              on="snapshot_ts", how="inner")
        .groupBy("week_start")
        .agg(
            F.sum(F.col("in_band").cast("int")).alias("in_band_count"),
            F.count("*").alias("target_count"),
            F.sum(F.when(~F.col("in_band") & (F.col("drift_pp") < 0), 1).otherwise(0)).alias("under_count"),
            F.sum(F.when(~F.col("in_band") & (F.col("drift_pp") > 0), 1).otherwise(0)).alias("over_count"),
            F.min(F.col("drift_pp")).alias("worst_drift_pp"),
        )
    )

    out = close.join(band, on="week_start", how="left")

    order = Window.orderBy("week_start")
    out = (
        out.withColumn("week_no", F.row_number().over(order))
        .withColumn("equity_prev_week", F.lag("equity_close").over(order))
        .withColumn("in_band_prev_week", F.lag("in_band_count").over(order))
        .withColumn("wow_abs", (F.col("equity_close") - F.col("equity_prev_week")).cast(MONEY))
        .withColumn(
            "wow_pct",
            F.when(
                F.col("equity_prev_week") > 0,
                (F.col("equity_close") / F.col("equity_prev_week") - 1) * 100,
            ).cast(PCT),
        )
    )

    if realized is not None:
        rw = (
            realized.withColumn("week_start", F.to_date(F.date_trunc("week", F.col("filled_at"))))
            .groupBy("week_start")
            .agg(F.sum("realized_pnl").alias("realized_pnl_week"))
        )
        out = out.join(rw, on="week_start", how="left")
    else:
        out = out.withColumn("realized_pnl_week", F.lit(0).cast(MONEY))

    inception = F.lit(float(inception_equity)).cast(MONEY)
    out = (
        out.withColumn("equity_inception", inception)
        .withColumn("since_inception_abs", (F.col("equity_close") - inception).cast(MONEY))
        .withColumn(
            "since_inception_pct",
            F.when(inception > 0, (F.col("equity_close") / inception - 1) * 100).cast(PCT),
        )
    )

    return out.withColumn(
        "realized_pnl_week", F.coalesce(F.col("realized_pnl_week"), F.lit(0).cast(MONEY))
    ).withColumn(
        "realized_pnl_cumulative",
        F.sum("realized_pnl_week").over(order.rowsBetween(Window.unboundedPreceding, 0)).cast(MONEY),
    ).orderBy("week_start")
