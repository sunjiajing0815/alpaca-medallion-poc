"""Silver: typed, de-duplicated, quality-gated.

These are materialized views rather than streaming tables, and that is a
deliberate choice for this POC. De-duplication ("latest write per snapshot
wins") needs to see the whole key group; doing that in a stream means
watermarks and state stores, which is a lot of machinery for ten rows an hour.
A full recompute of silver at this volume costs seconds. If the account ever
grows to the point where it doesn't, the swap to `@dp.table` +
`dropDuplicatesWithinWatermark` is a contained change -- the transform
functions themselves don't move.

Expectations are tiered on purpose:
  expect            -> record it, keep the row, show it on the pipeline graph
  expect_or_drop    -> the row is unusable but the run is fine
  expect_or_fail    -> the data is wrong in a way a human must look at
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp

sys.path.append(str(Path(__file__).resolve().parents[1]))

from common import transforms as tr  # noqa: E402
from common.config import load_policy  # noqa: E402

POLICY = load_policy()


@dp.materialized_view(
    name="silver_account",
    comment="Typed account snapshots, latest write per snapshot_ts.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("equity_positive", "equity > 0")
@dp.expect_or_drop("has_account_id", "account_id IS NOT NULL")
@dp.expect("cash_not_negative", "cash >= 0")
@dp.expect(
    "snapshot_is_recent",
    "snapshot_ts > current_timestamp() - INTERVAL 3 DAYS",
)
def silver_account():
    return tr.silver_account(spark.read.table("bronze_account"))  # noqa: F821


@dp.materialized_view(
    name="silver_positions",
    comment="Typed open positions, one row per (snapshot_ts, symbol).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("qty_non_zero", "qty <> 0")
@dp.expect_or_drop("price_positive", "current_price > 0")
@dp.expect_or_drop("has_market_value", "market_value IS NOT NULL")
@dp.expect("side_known", "side IN ('long', 'short')")
def silver_positions():
    return tr.silver_positions(spark.read.table("bronze_positions"))  # noqa: F821


@dp.materialized_view(
    name="silver_orders",
    comment="Filled orders, de-duplicated on order_id across overlapping pulls.",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("filled_qty_positive", "filled_qty > 0")
@dp.expect_or_drop("has_fill_price", "filled_avg_price IS NOT NULL")
@dp.expect("side_known", "side IN ('buy', 'sell')")
def silver_orders():
    return tr.silver_orders(spark.read.table("bronze_orders"))  # noqa: F821


@dp.materialized_view(
    name="silver_bars",
    comment="Hourly OHLCV, one row per (symbol, timeframe, bar_ts).",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("ohlc_sane", "high >= low AND close > 0")
@dp.expect("volume_present", "volume IS NOT NULL")
def silver_bars():
    return tr.silver_bars(spark.read.table("bronze_bars"))  # noqa: F821


@dp.materialized_view(
    name="silver_target_weights",
    comment=(
        "Allocation policy as a table. Bands are derived from the policy "
        "(band_pp = max(min_band_pp, band_rel * target_pct)) so floors and "
        "ceilings can never go stale relative to the targets."
    ),
    table_properties={"quality": "silver"},
)
@dp.expect_or_fail("targets_sum_sane", "target_pct > 0 AND target_pct <= 100")
def silver_target_weights():
    return tr.silver_targets(POLICY, spark)  # noqa: F821
