"""Thin Alpaca REST client for the ingest task.

Deliberately dependency-light (``requests`` only) so it runs on serverless
compute with no cluster library install. All four datasets are returned as
lists of flat dicts with a ``snapshot_ts`` stamped on every record, which is
what the bronze Auto Loader streams expect.

Auth: Alpaca uses two headers, not OAuth.
    APCA-API-KEY-ID / APCA-API-SECRET-KEY
Paper trading base URL is https://paper-api.alpaca.markets and the API spec is
identical to live, so the only thing that changes between environments is the
key pair and the host.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

import requests

TIMEOUT = 30
MAX_RETRIES = 4
BACKOFF_SECONDS = 2.0


class AlpacaError(RuntimeError):
    pass


class AlpacaClient:
    def __init__(
        self,
        key_id: str,
        secret_key: str,
        base_url: str = "https://paper-api.alpaca.markets",
        data_url: str = "https://data.alpaca.markets",
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.data_url = data_url.rstrip("/")
        self._session = requests.Session()
        self._session.headers.update(
            {
                "APCA-API-KEY-ID": key_id,
                "APCA-API-SECRET-KEY": secret_key,
                "accept": "application/json",
            }
        )

    # ------------------------------------------------------------------ http
    def _get(self, url: str, params: dict | None = None) -> Any:
        last_error: Exception | None = None
        for attempt in range(MAX_RETRIES):
            try:
                resp = self._session.get(url, params=params, timeout=TIMEOUT)
                if resp.status_code == 429:  # rate limited, honour a backoff
                    time.sleep(BACKOFF_SECONDS * (2**attempt))
                    continue
                resp.raise_for_status()
                return resp.json()
            except Exception as exc:  # noqa: BLE001 - retry on anything transient
                last_error = exc
                time.sleep(BACKOFF_SECONDS * (2**attempt))
        raise AlpacaError(f"GET {url} failed after {MAX_RETRIES} attempts") from last_error

    # -------------------------------------------------------------- datasets
    def account(self, snapshot_ts: str) -> list[dict]:
        """GET /v2/account -> one row per snapshot."""
        row = self._get(f"{self.base_url}/v2/account")
        return [{"snapshot_ts": snapshot_ts, **row}]

    def positions(self, snapshot_ts: str) -> list[dict]:
        """GET /v2/positions -> one row per open position per snapshot."""
        rows = self._get(f"{self.base_url}/v2/positions")
        return [{"snapshot_ts": snapshot_ts, **row} for row in rows]

    def orders(self, snapshot_ts: str, since: datetime | None = None) -> list[dict]:
        """GET /v2/orders -> closed orders in the lookback window.

        The lookback overlaps deliberately (default 3 days). Bronze is
        append-only and silver de-duplicates on order id + updated_at, so
        re-reading the same order is harmless and makes the ingest idempotent
        across missed runs.
        """
        since = since or (datetime.now(timezone.utc) - timedelta(days=3))
        rows = self._get(
            f"{self.base_url}/v2/orders",
            params={
                "status": "closed",
                "after": since.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
                "limit": 500,
                "direction": "asc",
                "nested": "false",
            },
        )
        return [{"snapshot_ts": snapshot_ts, **row} for row in rows]

    def bars(
        self,
        snapshot_ts: str,
        symbols: Iterable[str],
        timeframe: str = "1Hour",
        lookback_hours: int = 6,
    ) -> list[dict]:
        """Hourly OHLCV for equities and crypto, flattened to one row per bar.

        Equities and crypto live on different market-data endpoints, so the
        symbol list is split by the ``USD`` suffix convention Alpaca uses for
        crypto pairs (BTCUSD, ETHUSD, ...).
        """
        symbols = sorted({s for s in symbols if s})
        if not symbols:
            return []

        start = (datetime.now(timezone.utc) - timedelta(hours=lookback_hours)).replace(
            minute=0, second=0, microsecond=0
        )
        params = {
            "timeframe": timeframe,
            "start": start.isoformat().replace("+00:00", "Z"),
            "limit": 10000,
        }

        equities = [s for s in symbols if not s.endswith("USD")]
        cryptos = [s for s in symbols if s.endswith("USD")]

        out: list[dict] = []
        if equities:
            payload = self._get(
                f"{self.data_url}/v2/stocks/bars",
                params={**params, "symbols": ",".join(equities), "adjustment": "raw", "feed": "iex"},
            )
            out += _flatten_bars(payload.get("bars", {}), snapshot_ts, "us_equity", timeframe)
        if cryptos:
            payload = self._get(
                f"{self.data_url}/v1beta3/crypto/us/bars",
                params={**params, "symbols": ",".join(_crypto_pair(s) for s in cryptos)},
            )
            out += _flatten_bars(payload.get("bars", {}), snapshot_ts, "crypto", timeframe)
        return out

    def clock(self) -> dict:
        """GET /v2/clock - used to tag snapshots taken while the market is shut."""
        return self._get(f"{self.base_url}/v2/clock")


def _crypto_pair(symbol: str) -> str:
    """BTCUSD -> BTC/USD, which is what the crypto data API expects."""
    return symbol if "/" in symbol else f"{symbol[:-3]}/{symbol[-3:]}"


def _flatten_bars(bars: dict, snapshot_ts: str, asset_class: str, timeframe: str) -> list[dict]:
    rows: list[dict] = []
    for symbol, series in bars.items():
        clean = symbol.replace("/", "")
        for bar in series:
            rows.append(
                {
                    "snapshot_ts": snapshot_ts,
                    "symbol": clean,
                    "asset_class": asset_class,
                    "timeframe": timeframe,
                    "bar_ts": bar.get("t"),
                    "open": bar.get("o"),
                    "high": bar.get("h"),
                    "low": bar.get("l"),
                    "close": bar.get("c"),
                    "volume": bar.get("v"),
                    "trade_count": bar.get("n"),
                    "vwap": bar.get("vw"),
                }
            )
    return rows
