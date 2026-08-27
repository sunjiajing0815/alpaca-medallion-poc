"""Central configuration for the Alpaca medallion POC.

Every path and name is derived from three values so the same code runs in dev,
staging and prod without edits:

    CATALOG   Unity Catalog catalog             (bundle var: catalog)
    SCHEMA    UC schema holding all tables      (bundle var: schema)
    VOLUME    UC volume holding raw landing files

In a Databricks job or pipeline these arrive as Spark conf entries that the
asset bundle sets (see resources/pipeline.yml and resources/ingest_job.yml).
Locally they fall back to environment variables, then to dev defaults.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

_DEFAULTS = {
    "catalog": "trading_poc",
    "schema": "paper_account",
    "volume": "landing",
    "alpaca_base_url": "https://paper-api.alpaca.markets",
    "alpaca_data_url": "https://data.alpaca.markets",
    "secret_scope": "alpaca",
}


def _conf(key: str) -> str:
    """Spark conf -> env var -> default. Works on and off Databricks."""
    try:
        from pyspark.sql import SparkSession

        active = SparkSession.getActiveSession()
        if active is not None:
            value = active.conf.get(f"poc.{key}", None)
            if value:
                return value
    except Exception:  # pragma: no cover - no Spark in some contexts
        pass
    return os.environ.get(f"POC_{key.upper()}", _DEFAULTS[key])


@dataclass(frozen=True)
class Settings:
    catalog: str = field(default_factory=lambda: _conf("catalog"))
    schema: str = field(default_factory=lambda: _conf("schema"))
    volume: str = field(default_factory=lambda: _conf("volume"))
    alpaca_base_url: str = field(default_factory=lambda: _conf("alpaca_base_url"))
    alpaca_data_url: str = field(default_factory=lambda: _conf("alpaca_data_url"))
    secret_scope: str = field(default_factory=lambda: _conf("secret_scope"))

    # ---- storage locations -------------------------------------------------
    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    def landing(self, dataset: str) -> str:
        """Raw NDJSON drop zone for one Alpaca dataset."""
        return f"{self.volume_root}/alpaca/{dataset}"

    def checkpoint(self, dataset: str) -> str:
        """Auto Loader schema + checkpoint location, kept beside the data."""
        return f"{self.volume_root}/_checkpoints/{dataset}"

    def table(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


# Datasets pulled from Alpaca each run. Order matters only for logging.
DATASETS = ("account", "positions", "orders", "bars")

# Bars are only useful for symbols we actually care about; keep it to the
# target universe plus anything currently held (resolved at ingest time).
BAR_TIMEFRAME = "1Hour"


def load_policy(path: str | Path | None = None) -> dict:
    """Load conf/targets.json. Falls back to the copy shipped in the repo."""
    if path is None:
        path = Path(__file__).resolve().parents[2] / "conf" / "targets.json"
    with open(path) as fh:
        return json.load(fh)


settings = Settings()
