from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from producer.replay import replay


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description="Replay raw TLC Parquet rows to Kafka")
    result.add_argument("--file", default="data/raw/yellow_tripdata_2024-01.parquet")
    result.add_argument("--rate", type=float, default=100.0, help="events per second")
    result.add_argument("--max-rows", type=int)
    result.add_argument("--start-row", type=int, default=0)
    result.add_argument("--end-row", type=int, help="exclusive physical row index")
    result.add_argument("--event-date", help="filter to specific pickup date YYYY-MM-DD")
    result.add_argument("--outliers", action="store_true", help="filter to pickup dates outside 2024-01-01..2024-01-31")
    result.add_argument("--dry-run-output", help="write JSON lines to file instead of Kafka")
    result.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    result.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "taxi.trips.raw"))
    result.add_argument(
        "--result-dir",
        default=None,
        help="directory for producer result JSON (defaults to PRODUCER_RESULT_DIR or /tmp/results)",
    )
    return result


def main() -> int:
    args = parser().parse_args()
    result = replay(**vars(args))
    print(json.dumps(result, indent=2))
    return 1 if result["status"] == "failed" else 0
