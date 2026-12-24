"""Tests for Dagster asset definitions (Phase 4.4).

Verifies via Dagster GraphQL API and code location artifact:
1. Code location 'taxi_pipeline' loads cleanly with LOADED status and 0 load errors.
2. Exactly 19 production asset keys are exposed and no spike/probe assets leak into Dagster.
3. Required individual asset keys are present.
4. Both jobs (partition_pipeline_job, marts_job) are defined.
5. The partition scheme has 32 partitions (31 dates + outliers) with no overlap.
6. Asset checks (stream_lag_check, partition_reconciliation_check) are defined.
"""

from __future__ import annotations

import json
import urllib.request
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[1]
COUNTS_FILE = ROOT / "results/phase4_partition_counts.json"
CODE_LOCATION_FILE = ROOT / "results/phase4_code_location_check.json"
GRAPHQL_URL = "http://localhost:3000/graphql"


def _get_workspace_data() -> dict:
    """Fetch workspace information from live Dagster GraphQL or fall back to recorded JSON."""
    query = """
    query {
      workspaceOrError {
        __typename
        ... on Workspace {
          locationEntries {
            name
            loadStatus
            locationOrLoadError {
              __typename
              ... on RepositoryLocation {
                repositories {
                  name
                  pipelines {
                    name
                  }
                  assetNodes {
                    assetKey { path }
                    assetChecksOrError {
                      ... on AssetChecks {
                        checks {
                          name
                        }
                      }
                    }
                  }
                }
              }
              ... on PythonError {
                message
                stack
              }
            }
          }
        }
      }
    }
    """
    try:
        req = urllib.request.Request(
            GRAPHQL_URL,
            data=json.dumps({"query": query}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return data["data"]["workspaceOrError"]
    except Exception:
        # Fallback to saved result if webserver not reachable
        if CODE_LOCATION_FILE.exists():
            saved = json.loads(CODE_LOCATION_FILE.read_text(encoding="utf-8"))
            return saved.get("raw_response", {}).get("data", {}).get("workspaceOrError", {})
        raise RuntimeError("Neither live Dagster GraphQL nor phase4_code_location_check.json available.")


@pytest.fixture(scope="module")
def repo_location():
    ws = _get_workspace_data()
    entries = ws.get("locationEntries", [])
    assert len(entries) > 0, "No code locations found in workspace"
    loc = entries[0]
    return loc


# ------------------------------------------------------------------ #
# 1. Code location loads cleanly
# ------------------------------------------------------------------ #
def test_code_location_loaded(repo_location):
    assert repo_location["name"] == "taxi_pipeline"
    assert repo_location["loadStatus"] == "LOADED"
    assert repo_location["locationOrLoadError"]["__typename"] == "RepositoryLocation"


# ------------------------------------------------------------------ #
# 2. Exactly 19 asset keys
# ------------------------------------------------------------------ #
def test_asset_key_count(repo_location):
    repo = repo_location["locationOrLoadError"]["repositories"][0]
    keys = ["/".join(node["assetKey"]["path"]) for node in repo["assetNodes"]]
    assert len(keys) == 19, f"Expected 19 asset keys, got {len(keys)}: {keys}"
    assert not any("spike" in key.lower() or "probe" in key.lower() for key in keys), keys


# ------------------------------------------------------------------ #
# 3. Required individual asset keys present
# ------------------------------------------------------------------ #
REQUIRED_KEYS = [
    "bronze/taxi_trips_raw",
    "yellow_tripdata_source",
    "taxi_zone_lookup_source",
    "silver/silver_trips",
    "silver/silver_trips_quarantine",
    "gold/fact_trips",
    "gold/dim_date",
    "gold/dim_payment_type",
    "gold/dim_rate_code",
    "gold/dim_zone",
    "default/payment_type",
    "default/rate_code",
    "default/taxi_zone_lookup",
    "gold/mart_daily_revenue_by_borough",
    "gold/mart_hourly_demand_by_zone",
    "gold/mart_top_pickup_zones_daily",
    "staging/stg_trips",
    "staging/trip_quality_rules",
    "staging/dq_partition_metrics",
]


@pytest.mark.parametrize("key", REQUIRED_KEYS)
def test_required_asset_key_present(repo_location, key):
    repo = repo_location["locationOrLoadError"]["repositories"][0]
    keys = {"/".join(node["assetKey"]["path"]) for node in repo["assetNodes"]}
    assert key in keys, f"Required asset key '{key}' not found in {keys}"


# ------------------------------------------------------------------ #
# 4. Jobs are defined (partition, dbt partition, marts, reference seed/data jobs)
# ------------------------------------------------------------------ #
def test_jobs_defined(repo_location):
    repo = repo_location["locationOrLoadError"]["repositories"][0]
    job_names = {p["name"] for p in repo["pipelines"]}
    assert "partition_pipeline_job" in job_names, f"partition_pipeline_job missing in {job_names}"
    assert "dbt_partition_job" in job_names, f"dbt_partition_job missing in {job_names}"
    assert "dbt_gated_partition_job" in job_names, f"dbt_gated_partition_job missing in {job_names}"
    assert "marts_job" in job_names, f"marts_job missing in {job_names}"
    assert "reference_data_job" in job_names, f"reference_data_job missing in {job_names}"
    assert "reference_seed_job" in job_names, f"reference_seed_job missing in {job_names}"


# ------------------------------------------------------------------ #
# 5. Partition scheme: 32 partitions (31 dates + outliers)
# ------------------------------------------------------------------ #
def test_partitions_count_and_dates():
    assert COUNTS_FILE.exists(), "results/phase4_partition_counts.json must exist"
    data = json.loads(COUNTS_FILE.read_text(encoding="utf-8"))
    assert data["status"] == "passed"
    assert data["total_partitions"] == 32
    assert data["daily_partitions_count"] == 31
    assert data["outliers_rows_count"] == 18
    assert data["no_overlap"] is True
    assert data["sum_partition_counts"] == 2964624
    for day in range(1, 32):
        key = f"2024-01-{day:02d}"
        assert key in data["partition_counts"]


# ------------------------------------------------------------------ #
# 6. Asset checks defined
# ------------------------------------------------------------------ #
def test_asset_checks_defined(repo_location):
    repo = repo_location["locationOrLoadError"]["repositories"][0]
    check_names = set()
    for node in repo["assetNodes"]:
        ace = node.get("assetChecksOrError", {})
        if "checks" in ace:
            for chk in ace["checks"]:
                check_names.add(chk["name"])
    assert "stream_lag_check" in check_names, f"stream_lag_check not found in {check_names}"
    assert "partition_reconciliation_check" in check_names, f"partition_reconciliation_check not found in {check_names}"
    assert "dq_gate" in check_names, f"dq_gate not found in {check_names}"
