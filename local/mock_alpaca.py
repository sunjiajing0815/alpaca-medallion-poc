"""Generate Alpaca-shaped NDJSON so the pipeline can be run without credentials.

The output is byte-compatible with what src/ingest/fetch_alpaca.py writes: same
directory layout, same field names, same all-strings-for-numbers convention.
That matters -- if the mock were "cleaner" than the real API, the pipeline would
pass locally and fail on the first real run.

Week 13 is generated to land on the exact figures from the reference cards
(equity 102,809; the ten policy weights; 5 of 10 in band), so the local run is a
real assertion about the gold logic and not just a smoke test.
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

ACCOUNT_ID = "8f3c1a6e-0b2d-4f77-9c31-2e6b5a0d1f42"
INCEPTION_EQUITY = 100_000.0

# Week 13 close, straight off the reference card.
WEEK13_EQUITY = 102_809.0
WEEK13_WEIGHTS = {
    "QQQ": 20.8,
    "VOO": 20.5,
    "TQQQ": 0.7,
    "MSFT": 5.2,
    "BTCUSD": 4.4,
    "AMZN": 4.0,
    "GOOG": 4.0,
    "BRK.B": 3.9,
    "ISRG": 3.0,
    "MU": 0.0,
}
PRICES = {
    "QQQ": 486.20, "VOO": 552.10, "TQQQ": 78.45, "MSFT": 431.60,
    "BTCUSD": 61250.00, "AMZN": 188.30, "GOOG": 176.90, "BRK.B": 452.75,
    "ISRG": 498.10, "MU": 104.20,
}
ENTRY = {s: round(p * random.Random(hash(s) & 0xFFFF).uniform(0.86, 1.04), 2) for s, p in PRICES.items()}
CRYPTO = {"BTCUSD"}


def _num(x: float, places: int = 6) -> str:
    """Alpaca hands back numbers as JSON strings; so does the mock."""
    return f"{x:.{places}f}"


def _weekly_equity(week_no: int) -> float:
    """A plausible 13-week path that terminates exactly on the card figure."""
    if week_no == 13:
        return WEEK13_EQUITY
    if week_no == 12:
        return WEEK13_EQUITY + 460.0  # the card's -$460 WoW
    rng = random.Random(1000 + week_no)
    drift = 1.0 + (week_no / 13.0) * 0.0326
    return round(INCEPTION_EQUITY * drift * rng.uniform(0.994, 1.006), 2)


def _weights_for_week(week_no: int) -> dict[str, float]:
    if week_no == 13:
        return dict(WEEK13_WEIGHTS)
    if week_no == 12:
        # Week 12 had 7 of 10 in band: BTC and ISRG were closer, QQQ was inside.
        w = dict(WEEK13_WEIGHTS)
        w.update({"QQQ": 21.9, "ISRG": 4.1, "BTCUSD": 4.1})
        return w
    rng = random.Random(500 + week_no)
    return {s: max(0.0, round(v * rng.uniform(0.92, 1.08), 2)) for s, v in WEEK13_WEIGHTS.items()}


def build_snapshots(weeks: int = 13, snapshots_per_week: int = 5) -> list[dict]:
    """Return an ordered list of {ts, equity, weights} to render as files."""
    # Anchor so that week 13's final snapshot is Friday 2026-08-21 20:00Z
    final = datetime(2026, 8, 21, 20, 0, tzinfo=timezone.utc)
    out: list[dict] = []
    for week_no in range(1, weeks + 1):
        weeks_back = weeks - week_no
        friday = final - timedelta(weeks=weeks_back)
        eq_close = _weekly_equity(week_no)
        weights = _weights_for_week(week_no)
        for i in range(snapshots_per_week):
            # snapshots_per_week hourly-ish points ending at Friday's close
            ts = friday - timedelta(hours=(snapshots_per_week - 1 - i) * 6)
            is_close = i == snapshots_per_week - 1
            rng = random.Random(f"{week_no}-{i}")
            eq = eq_close if is_close else round(eq_close * rng.uniform(0.995, 1.005), 2)
            out.append({"ts": ts, "equity": eq, "weights": weights, "is_close": is_close})
    return out


def render(root: Path, weeks: int = 13, snapshots_per_week: int = 5) -> dict[str, int]:
    counts = {"account": 0, "positions": 0, "bars": 0, "orders": 0}
    for snap in build_snapshots(weeks, snapshots_per_week):
        ts = snap["ts"].isoformat().replace("+00:00", "Z")
        equity = snap["equity"]
        weights = snap["weights"]

        invested = sum(equity * w / 100.0 for w in weights.values())
        cash = equity - invested

        account = [
            {
                "snapshot_ts": ts,
                "id": ACCOUNT_ID,
                "account_number": "PA3XYZ9QW1",
                "status": "ACTIVE",
                "currency": "USD",
                "equity": _num(equity, 2),
                "last_equity": _num(equity * 0.999, 2),
                "cash": _num(cash, 2),
                "buying_power": _num(cash * 2, 2),
                "long_market_value": _num(invested, 2),
                "short_market_value": "0",
                "portfolio_value": _num(equity, 2),
            }
        ]

        positions = []
        for symbol, weight in weights.items():
            if weight <= 0:
                continue  # a zero-weight target has no position row -- that is the point
            mv = equity * weight / 100.0
            price = PRICES[symbol]
            qty = mv / price
            entry = ENTRY[symbol]
            positions.append(
                {
                    "snapshot_ts": ts,
                    "asset_id": f"mock-{symbol}",
                    "symbol": symbol,
                    "exchange": "CRYPTO" if symbol in CRYPTO else "NASDAQ",
                    "asset_class": "crypto" if symbol in CRYPTO else "us_equity",
                    "side": "long",
                    "qty": _num(qty, 9),
                    "qty_available": _num(qty, 9),
                    "avg_entry_price": _num(entry, 2),
                    "current_price": _num(price, 2),
                    "lastday_price": _num(price * 0.998, 2),
                    "market_value": _num(mv, 2),
                    "cost_basis": _num(qty * entry, 2),
                    "unrealized_pl": _num(qty * (price - entry), 2),
                    "unrealized_plpc": _num((price / entry) - 1, 6),
                    "unrealized_intraday_pl": _num(mv * 0.001, 2),
                    "change_today": "0.002",
                    "asset_marginable": symbol not in CRYPTO,
                }
            )

        bars = []
        for symbol, price in PRICES.items():
            rng = random.Random(f"bar-{symbol}-{ts}")
            o = price * rng.uniform(0.995, 1.005)
            bars.append(
                {
                    "snapshot_ts": ts,
                    "symbol": symbol,
                    "asset_class": "crypto" if symbol in CRYPTO else "us_equity",
                    "timeframe": "1Hour",
                    "bar_ts": ts,
                    "open": _num(o, 4),
                    "high": _num(max(o, price) * 1.002, 4),
                    "low": _num(min(o, price) * 0.998, 4),
                    "close": _num(price, 4),
                    "volume": _num(rng.uniform(1e5, 5e6), 2),
                    "trade_count": rng.randint(500, 50000),
                    "vwap": _num((o + price) / 2, 4),
                }
            )

        for dataset, rows in (("account", account), ("positions", positions), ("bars", bars)):
            if not rows:
                continue
            day = ts[:10]
            out_dir = root / dataset / f"dt={day}"
            out_dir.mkdir(parents=True, exist_ok=True)
            with open(out_dir / f"{ts.replace(':', '-')}.json", "w") as fh:
                for row in rows:
                    fh.write(json.dumps(row) + "\n")
            counts[dataset] += len(rows)

    # A couple of filled orders so realized PnL has something to chew on.
    orders_dir = root / "orders" / "dt=2026-08-19"
    orders_dir.mkdir(parents=True, exist_ok=True)
    orders = [
        {
            "snapshot_ts": "2026-08-19T20:00:00Z",
            "id": "ord-0001",
            "client_order_id": "cli-0001",
            "symbol": "ISRG",
            "side": "sell",
            "order_type": "market",
            "status": "filled",
            "filled_qty": "2",
            "filled_avg_price": "505.00",
            "submitted_at": "2026-08-19T19:55:00Z",
            "filled_at": "2026-08-19T19:55:03Z",
            "updated_at": "2026-08-19T19:55:03Z",
        },
        {
            "snapshot_ts": "2026-08-19T20:00:00Z",
            "id": "ord-0002",
            "client_order_id": "cli-0002",
            "symbol": "MU",
            "side": "buy",
            "order_type": "limit",
            "status": "filled",
            "filled_qty": "10",
            "filled_avg_price": "101.10",
            "submitted_at": "2026-08-19T18:00:00Z",
            "filled_at": "2026-08-19T18:02:11Z",
            "updated_at": "2026-08-19T18:02:11Z",
        },
    ]
    with open(orders_dir / "2026-08-19T20-00-00Z.json", "w") as fh:
        for row in orders:
            fh.write(json.dumps(row) + "\n")
    counts["orders"] = len(orders)
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="/tmp/alpaca_landing")
    parser.add_argument("--weeks", type=int, default=13)
    args = parser.parse_args()
    root = Path(args.root)
    counts = render(root, args.weeks)
    print(f"wrote to {root}: {json.dumps(counts)}")
