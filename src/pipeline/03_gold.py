"""Gold: the four tables the dashboard reads. Nothing else queries silver.

Each gold table maps to one thing a human wants to know:

    gold_portfolio_hourly   how has equity moved (the curve, the big number)
    gold_allocation         where is every holding vs its target, every hour
    gold_allocation_latest  the same, pinned to the newest snapshot (the chart)
    gold_weekly_summary     the Friday-close card: WoW, since Day 0, band count
    gold_realized_pnl       what has actually been booked, per sell fill
"""

import sys
from pathlib import Path

from pyspark import pipelines as dp

sys.path.append(str(Path(__file__).resolve().parents[1]))

from common import transforms as tr  # noqa: E402

# The account was funded with the Alpaca paper default. Override with the
# pipeline configuration key `poc.inception_equity` if the account is reset.
INCEPTION_EQUITY = float(spark.conf.get("poc.inception_equity", "100000"))  # noqa: F821


@dp.materialized_view(
    name="gold_portfolio_hourly",
    comment="Equity curve: one row per hourly snapshot with invested/cash split.",
    table_properties={"quality": "gold"},
)
@dp.expect_or_fail("equity_positive", "equity > 0")
@dp.expect("splits_add_up", "invested_pct + cash_pct BETWEEN 95 AND 105")
def gold_portfolio_hourly():
    return tr.gold_portfolio_hourly(spark.read.table("silver_account"))  # noqa: F821


@dp.materialized_view(
    name="gold_allocation",
    comment=(
        "Weight vs target vs band for every symbol in the policy at every "
        "snapshot. Targets with no position appear at 0% -- that gap is the "
        "signal, so it must not be joined away."
    ),
    table_properties={"quality": "gold"},
)
@dp.expect("weight_in_range", "weight_pct BETWEEN 0 AND 100")
@dp.expect_or_drop("has_equity_base", "equity > 0")
def gold_allocation():
    return tr.gold_allocation(
        spark.read.table("silver_positions"),  # noqa: F821
        spark.read.table("silver_account"),  # noqa: F821
        spark.read.table("silver_target_weights"),  # noqa: F821
    )


@dp.materialized_view(
    name="gold_allocation_latest",
    comment="Newest snapshot only -- the direct source for the allocation chart.",
    table_properties={"quality": "gold"},
)
def gold_allocation_latest():
    return tr.gold_allocation_latest(spark.read.table("gold_allocation"))  # noqa: F821


@dp.materialized_view(
    name="gold_realized_pnl",
    comment="Realized PnL per sell fill, average-cost basis taken from the "
    "position snapshot immediately preceding the fill.",
    table_properties={"quality": "gold"},
)
def gold_realized_pnl():
    return tr.gold_realized_pnl(
        spark.read.table("silver_orders"),  # noqa: F821
        spark.read.table("silver_positions"),  # noqa: F821
    )


@dp.materialized_view(
    name="gold_weekly_summary",
    comment="One row per trading week: close equity, WoW, since-inception, "
    "invested/cash split, and how many holdings finished inside their band.",
    table_properties={"quality": "gold"},
)
@dp.expect("band_count_sane", "in_band_count <= target_count")
def gold_weekly_summary():
    return tr.gold_weekly_summary(
        spark.read.table("gold_portfolio_hourly"),  # noqa: F821
        spark.read.table("gold_allocation"),  # noqa: F821
        spark.read.table("gold_realized_pnl"),  # noqa: F821
        inception_equity=INCEPTION_EQUITY,
    )
