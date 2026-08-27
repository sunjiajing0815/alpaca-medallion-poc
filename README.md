# Alpaca → Databricks medallion POC

Hourly snapshots of an Alpaca **paper** trading account, landed on a Unity Catalog
volume, refined through Delta Lake bronze → silver → gold by a Lakeflow declarative
pipeline, scheduled by a Databricks Workflow, and read by an AI/BI dashboard that
reproduces the weekly summary and allocation-vs-target cards.

Not real money. Not advice.

---

## What's here

```
conf/targets.json                  allocation policy: targets + band rule
databricks.yml                     asset bundle, dev + prod targets
resources/pipeline.yml             the Lakeflow pipeline
resources/ingest_job.yml           hourly Workflow + weekly summary Workflow
resources/dashboard.yml            AI/BI dashboard resource
dashboards/*.lvdash.json           dashboard definition (2 pages, 11 widgets)
src/common/config.py               one place for catalog/schema/volume/paths
src/common/alpaca_client.py        REST client: account, positions, orders, bars
src/common/transforms.py           ← all business logic, plain PySpark, testable
src/ingest/fetch_alpaca.py         task 1: API → NDJSON on the volume
src/ingest/verify_freshness.py     task 3: fail the run if gold didn't advance
src/pipeline/01_bronze.py          Auto Loader streaming tables
src/pipeline/02_silver.py          typed + de-duplicated + expectations
src/pipeline/03_gold.py            the five tables the dashboard reads
local/mock_alpaca.py               Alpaca-shaped fake data, no credentials needed
local/run_local.py                 runs the whole DAG on plain PySpark
tests/test_gold_metrics.py         pins gold to the reference cards
```

**The design decision that matters:** every transformation lives in
`src/common/transforms.py` as a plain `DataFrame -> DataFrame` function. The
pipeline modules are thin wrappers that add a decorator and a source table.
That means the logic runs — and is tested — without a Databricks workspace, and
what you verify locally is byte-for-byte the code that runs in the cloud.

---

## Try it in 60 seconds, no Databricks account

```bash
python -m venv .venv && source .venv/bin/activate
pip install "pyspark>=3.5" pytest
python local/run_local.py --generate --show
pytest tests/ -q
```

`--generate` writes 13 weeks of Alpaca-shaped NDJSON to `/tmp/alpaca_landing`,
then the runner builds bronze → silver → gold as Parquet under
`/tmp/alpaca_lakehouse` and prints the two cards. The mock data is tuned so
week 13 lands on the exact reference figures, which is what the test suite
asserts:

| Check | Expected |
|---|---|
| Equity | $102,809 |
| Week over week | −$460 (−0.45%) |
| Since Day 0 | +$2,809 (+2.8%) |
| Invested / cash | 66.5% / 33.5% |
| In band | 5 of 10 (was 7) |
| Drift, all ten holdings | −9.3, −5.0, −4.5, −4.2, −2.0, −1.1, −1.0, −1.0, −0.6, +0.2 |

If any of those move, the tests fail before anything deploys.

---

## Deploying to Databricks

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run hourly_refresh -t dev
```

Before the first deploy:

1. **Secrets.** `databricks secrets create-scope alpaca`, then put
   `api_key_id` and `api_secret_key` in it. The code never sees a literal key.
2. **Catalog, schema, volume.**
   ```sql
   CREATE CATALOG IF NOT EXISTS trading_poc_dev;
   CREATE SCHEMA  IF NOT EXISTS trading_poc_dev.paper_account;
   CREATE VOLUME  IF NOT EXISTS trading_poc_dev.paper_account.landing;
   ```
3. **Warehouse.** Set `warehouse_id` in `databricks.yml` (or pass
   `--var warehouse_id=...`) so the dashboard has something to run on.
4. **Workspace host.** Replace `<your-workspace>` in `databricks.yml`.

In the `dev` target both schedules deploy **paused**, so a deploy never starts
calling Alpaca on its own. Unpause when you're ready.

---

## The band rule

A holding is *in band* when it is within `max(1.25pp, 15% of target)` of its
target weight:

| Target | Band | Floor | Ceiling |
|---|---|---|---|
| 5% | ±1.25pp | 3.75% | 6.25% |
| 10% | ±1.50pp | 8.50% | 11.50% |
| 25% | ±3.75pp | 21.25% | 28.75% |

Floors and ceilings are **derived** in `silver_target_weights`, never typed into
the config. Change a target and the band moves with it; there is no way to leave
a stale floor behind. Both constants live in `conf/targets.json` under `policy`.

---

## Known caveats

- **`@dp.expect*` is Databricks-only.** Open-source Spark 4.2 ships
  `pyspark.pipelines` with `@dp.table` / `@dp.materialized_view` but *not* the
  expectation decorators — those are a Databricks extension. The pipeline
  modules therefore run on Databricks only; the local runner deliberately
  bypasses them and exercises `transforms.py` directly.
- **Silver is materialized views, not streams.** At ten rows an hour, a full
  recompute costs seconds and avoids watermark/state-store complexity for the
  "latest write per key wins" de-duplication. If volume grows, swap to
  `@dp.table` + `dropDuplicatesWithinWatermark`; `transforms.py` doesn't move.
- **Realized PnL is average-cost, not FIFO lots.** Each sell is matched to the
  `avg_entry_price` in the position snapshot immediately before the fill — the
  same basis Alpaca itself was carrying. Good enough for a paper account;
  replace with a lot ledger if this ever needs to be tax-accurate.
- **The `.lvdash.json` is a starting point.** AI/BI's serialization format isn't
  fully published. Deploy it, adjust in the UI, then re-export over the file to
  keep the bundle authoritative.
- **IEX feed by default.** `alpaca_client.bars()` requests `feed=iex`, which is
  what a free Alpaca plan gets. Switch to `sip` if the account is entitled.
