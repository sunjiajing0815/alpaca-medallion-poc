"""Assertions that pin the gold layer to the reference summary cards.

These are not smoke tests. Every number below was read off the Week 13 cards,
so a regression in the band arithmetic, the weekly close selection, or the
inception baseline breaks the build rather than quietly shipping a wrong
dashboard.

    pytest tests/ -q
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "src"))
sys.path.insert(0, str(REPO / "local"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import mock_alpaca  # noqa: E402
from common import transforms as tr  # noqa: E402
from common.config import load_policy  # noqa: E402

# Week 13, straight off the cards.
EXPECTED_EQUITY = 102_809.0
EXPECTED_WOW = -460.0
EXPECTED_SINCE_DAY0 = 2_809.0
EXPECTED_IN_BAND = 5
EXPECTED_IN_BAND_PREV = 7
EXPECTED_DRIFT = {
    "TQQQ": -9.3, "MU": -5.0, "VOO": -4.5, "QQQ": -4.2, "ISRG": -2.0,
    "BRK.B": -1.1, "AMZN": -1.0, "GOOG": -1.0, "BTC": -0.6, "MSFT": 0.2,
}
IN_BAND_SYMBOLS = {"BRK.B", "AMZN", "GOOG", "BTC", "MSFT"}


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.appName("test-gold")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def gold(spark, tmp_path_factory):
    landing = tmp_path_factory.mktemp("landing")
    mock_alpaca.render(landing)

    def read(dataset):
        df = spark.read.json(str(landing / dataset / "*" / "*.json"))
        df = df.select([F.col(c).cast("string").alias(c) for c in df.columns])
        return tr.add_ingest_metadata(df, "alpaca")

    account = tr.silver_account(read("account"))
    positions = tr.silver_positions(read("positions"))
    orders = tr.silver_orders(read("orders"))
    targets = tr.silver_targets(load_policy(), spark)

    hourly = tr.gold_portfolio_hourly(account)
    alloc = tr.gold_allocation(positions, account, targets)
    realized = tr.gold_realized_pnl(orders, positions)
    weekly = tr.gold_weekly_summary(hourly, alloc, realized, inception_equity=100_000.0)
    return {
        "hourly": hourly,
        "alloc": alloc,
        "latest": tr.gold_allocation_latest(alloc),
        "weekly": weekly,
        "realized": realized,
    }


@pytest.fixture(scope="session")
def week13(gold):
    rows = gold["weekly"].orderBy(F.col("week_no").desc()).limit(1).collect()
    assert rows, "gold_weekly_summary produced no weeks"
    return rows[0]


# --------------------------------------------------------------- summary card
def test_equity_matches_card(week13):
    assert float(week13["equity_close"]) == pytest.approx(EXPECTED_EQUITY, abs=0.5)


def test_week_over_week(week13):
    assert float(week13["wow_abs"]) == pytest.approx(EXPECTED_WOW, abs=0.5)
    assert float(week13["wow_pct"]) == pytest.approx(-0.45, abs=0.01)


def test_since_inception_is_measured_from_day_zero(week13):
    """Not from week 1's close -- that bug would read +$0 in week 1 forever."""
    assert float(week13["since_inception_abs"]) == pytest.approx(EXPECTED_SINCE_DAY0, abs=0.5)
    assert float(week13["since_inception_pct"]) == pytest.approx(2.8, abs=0.05)


def test_invested_and_cash_split(week13):
    invested, cash = float(week13["invested_pct"]), float(week13["cash_pct"])
    assert invested == pytest.approx(66.5, abs=0.6)
    assert cash == pytest.approx(33.5, abs=0.6)
    assert invested + cash == pytest.approx(100.0, abs=0.01)


def test_band_coverage_and_its_prior_week(week13):
    assert int(week13["in_band_count"]) == EXPECTED_IN_BAND
    assert int(week13["target_count"]) == 10
    assert int(week13["in_band_prev_week"]) == EXPECTED_IN_BAND_PREV


# ------------------------------------------------------------ allocation card
def test_every_drift_matches_the_card(gold):
    rows = {r["display_symbol"]: float(r["drift_pp"]) for r in gold["latest"].collect()}
    assert set(rows) == set(EXPECTED_DRIFT)
    for symbol, expected in EXPECTED_DRIFT.items():
        assert rows[symbol] == pytest.approx(expected, abs=0.05), symbol


def test_in_band_set_matches_the_card(gold):
    actual = {r["display_symbol"] for r in gold["latest"].collect() if r["in_band"]}
    assert actual == IN_BAND_SYMBOLS


def test_zero_weight_target_still_appears(gold):
    """MU is held at 0% and must show up as a -5.0pp gap, not vanish."""
    mu = gold["latest"].filter(F.col("symbol") == "MU").collect()
    assert len(mu) == 1
    assert float(mu[0]["weight_pct"]) == 0.0
    assert mu[0]["band_status"] == "under"


def test_band_width_is_derived_not_hardcoded(gold):
    """band_pp = max(1.25, 0.15 * target): 1.25pp at 5%, 1.5 at 10%, 3.75 at 25%."""
    rows = {r["display_symbol"]: r for r in gold["latest"].collect()}
    assert float(rows["MSFT"]["band_pp"]) == pytest.approx(1.25, abs=0.001)
    assert float(rows["TQQQ"]["band_pp"]) == pytest.approx(1.50, abs=0.001)
    assert float(rows["QQQ"]["band_pp"]) == pytest.approx(3.75, abs=0.001)


def test_weights_sum_to_invested_share(gold, week13):
    total = gold["latest"].agg(F.sum("weight_pct").alias("t")).collect()[0]["t"]
    assert float(total) == pytest.approx(float(week13["invested_pct"]), abs=0.1)


# -------------------------------------------------------------------- plumbing
def test_silver_dedupes_repeated_snapshots(spark, gold):
    dupes = (
        gold["alloc"]
        .groupBy("snapshot_ts", "symbol")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    assert dupes == 0, "gold_allocation must be unique on (snapshot_ts, symbol)"


def test_realized_pnl_uses_average_cost_at_time_of_sale(gold):
    rows = gold["realized"].collect()
    assert len(rows) == 1, "only the sell fill should realize PnL; the buy should not"
    row = rows[0]
    assert row["symbol"] == "ISRG"
    expected = float(row["filled_qty"]) * (
        float(row["filled_avg_price"]) - float(row["avg_entry_price"])
    )
    assert float(row["realized_pnl"]) == pytest.approx(expected, abs=0.01)


def test_equity_curve_is_monotonic_in_time(gold):
    ts = [r["snapshot_ts"] for r in gold["hourly"].orderBy("snapshot_ts").collect()]
    assert ts == sorted(ts)
    assert len(set(ts)) == len(ts), "duplicate snapshot timestamps reached gold"
