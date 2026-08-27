"""Task 1 of the hourly workflow: pull Alpaca -> land NDJSON on a UC Volume.

This is the only component that talks to the outside world, and it is
deliberately dumb: no reshaping, no joins, no business rules. It writes what
Alpaca said, when it said it, and stops. Everything downstream is replayable
from these files, which is the point of having a landing zone at all.

Layout written:
    /Volumes/<catalog>/<schema>/landing/alpaca/<dataset>/dt=<YYYY-MM-DD>/<ts>.json

One file per dataset per run, NDJSON, never overwritten -- so a re-run of a
failed hour adds a file rather than mutating one, and Auto Loader picks it up
exactly once.

Run as a Python task (serverless is fine; it needs no Spark at all beyond the
Volume write, which goes through the local filesystem mount).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from common.alpaca_client import AlpacaClient  # noqa: E402
from common.config import BAR_TIMEFRAME, load_policy, settings  # noqa: E402


def _credentials() -> tuple[str, str]:
    """Databricks secrets first, env vars as the local fallback.

    Keys never appear in the notebook, the job JSON, or the logs. Rotate by
    updating the secret scope; no code change, no redeploy.
    """
    try:
        from pyspark.dbutils import DBUtils  # type: ignore
        from pyspark.sql import SparkSession

        dbutils = DBUtils(SparkSession.builder.getOrCreate())
        scope = settings.secret_scope
        return (
            dbutils.secrets.get(scope, "api_key_id"),
            dbutils.secrets.get(scope, "api_secret_key"),
        )
    except Exception:
        key, secret = os.environ.get("ALPACA_API_KEY_ID"), os.environ.get("ALPACA_API_SECRET_KEY")
        if not key or not secret:
            raise RuntimeError(
                "No Alpaca credentials. On Databricks create the secret scope "
                f"'{settings.secret_scope}' with keys api_key_id / api_secret_key; "
                "locally export ALPACA_API_KEY_ID and ALPACA_API_SECRET_KEY."
            )
        return key, secret


def write_ndjson(rows: list[dict], dataset: str, snapshot_ts: str, root: str | None = None) -> str:
    """Append-only write of one run's rows for one dataset."""
    base = root or settings.landing(dataset)
    day = snapshot_ts[:10]
    out_dir = Path(base) / f"dt={day}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{snapshot_ts.replace(':', '-')}.json"
    with open(out_path, "w") as fh:
        for row in rows:
            fh.write(json.dumps(row, default=str) + "\n")
    return str(out_path)


def run(landing_root: str | None = None, skip_bars: bool = False) -> dict[str, int]:
    snapshot_ts = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    key, secret = _credentials()
    client = AlpacaClient(key, secret, settings.alpaca_base_url, settings.alpaca_data_url)

    account = client.account(snapshot_ts)
    positions = client.positions(snapshot_ts)
    orders = client.orders(snapshot_ts)

    # Bars for the union of the policy universe and whatever is actually held,
    # so a position opened off-policy still gets price history.
    policy_symbols = {t["symbol"] for t in load_policy()["targets"]}
    held_symbols = {p.get("symbol") for p in positions}
    bars = [] if skip_bars else client.bars(snapshot_ts, policy_symbols | held_symbols, BAR_TIMEFRAME)

    counts = {}
    for dataset, rows in (
        ("account", account),
        ("positions", positions),
        ("orders", orders),
        ("bars", bars),
    ):
        if not rows:
            print(f"[ingest] {dataset}: 0 rows, nothing written")
            counts[dataset] = 0
            continue
        root = f"{landing_root.rstrip('/')}/{dataset}" if landing_root else None
        path = write_ndjson(rows, dataset, snapshot_ts, root)
        counts[dataset] = len(rows)
        print(f"[ingest] {dataset}: {len(rows)} rows -> {path}")

    # An empty positions list is legitimate (flat account) but an empty account
    # response is not -- fail loudly rather than let the pipeline read silence.
    if counts["account"] == 0:
        raise RuntimeError("Alpaca returned no account row; failing the task so the run retries.")
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--landing-root", default=None, help="Override the Volume path (testing).")
    parser.add_argument("--skip-bars", action="store_true", help="Skip market-data calls.")
    args = parser.parse_args()
    print(json.dumps(run(args.landing_root, args.skip_bars)))
