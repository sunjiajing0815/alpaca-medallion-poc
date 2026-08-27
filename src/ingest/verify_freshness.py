"""Task 3 of the hourly workflow: prove gold actually moved.

A Lakeflow update can finish green while writing zero rows -- the source had
nothing new, an expectation dropped everything, a checkpoint was reset. The
dashboard then shows yesterday's numbers with today's timestamp on the page,
which is worse than an obvious outage. This task turns that silent case into a
red run.

Three checks, cheap enough to run every hour:
  1. the newest gold snapshot is younger than --max-age-minutes
  2. that snapshot has at least one row per policy target
  3. weights sum to something sane (guards a bad equity denominator)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.config import load_policy, settings  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-age-minutes", type=int, default=90)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    alloc = spark.read.table(settings.table("gold_allocation_latest"))
    expected_targets = len(load_policy()["targets"])

    row = alloc.agg(
        F.max("snapshot_ts").alias("latest_ts"),
        F.count("*").alias("row_count"),
        F.sum("weight_pct").alias("weight_sum"),
        F.sum(F.col("in_band").cast("int")).alias("in_band_count"),
    ).collect()[0]

    if row["latest_ts"] is None:
        print("FAIL gold_allocation_latest is empty")
        return 1

    age_minutes = (
        spark.sql("SELECT current_timestamp() AS now").collect()[0]["now"] - row["latest_ts"]
    ).total_seconds() / 60

    problems = []
    if age_minutes > args.max_age_minutes:
        problems.append(f"stale: newest snapshot is {age_minutes:.0f} min old")
    if row["row_count"] < expected_targets:
        problems.append(f"incomplete: {row['row_count']} rows, expected >= {expected_targets}")
    if row["weight_sum"] is None or not (0 <= float(row["weight_sum"]) <= 105):
        problems.append(f"weights implausible: sum = {row['weight_sum']}")

    print(
        f"[verify] latest={row['latest_ts']} age={age_minutes:.0f}min "
        f"rows={row['row_count']} weight_sum={row['weight_sum']} "
        f"in_band={row['in_band_count']}/{expected_targets}"
    )

    if problems:
        for p in problems:
            print(f"FAIL {p}")
        raise SystemExit(1)

    print("[verify] OK")
    return 0


if __name__ == "__main__":
    main()
