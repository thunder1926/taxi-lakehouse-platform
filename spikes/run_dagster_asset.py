"""Materialize the Phase 0 Dagster asset and persist its result status."""
import json
from pathlib import Path
from dagster import materialize
from dagster_assets import yellow_trip_profile

result = materialize([yellow_trip_profile])
summary = {"success": result.success, "asset_key": "yellow_trip_profile"}
Path(__file__).resolve().parents[1].joinpath("docs", "dagster_materialize.json").write_text(
    json.dumps(summary, indent=2), encoding="utf-8"
)
print(json.dumps(summary, indent=2))
if not result.success:
    raise SystemExit(1)
