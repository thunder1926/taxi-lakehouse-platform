"""Dagster asset spike that runs the real TLC Parquet profiling script."""
import json
from pathlib import Path
import subprocess
import sys

from dagster import Definitions, MaterializeResult, MetadataValue, asset

SPIKES = Path(__file__).resolve().parent


@asset(description="Runs the Phase 0 profiler against the downloaded TLC Parquet file.")
def yellow_trip_profile():
    result = subprocess.run(
        [sys.executable, str(SPIKES / "profile_dataset.py")],
        check=True,
        capture_output=True,
        text=True,
    )
    profile = json.loads(result.stdout)
    return MaterializeResult(
        metadata={
            "row_count": profile["row_count"],
            "pickup_datetime_min": MetadataValue.text(profile["pickup_datetime_min"]),
            "pickup_datetime_max": MetadataValue.text(profile["pickup_datetime_max"]),
        }
    )


defs = Definitions(assets=[yellow_trip_profile])
