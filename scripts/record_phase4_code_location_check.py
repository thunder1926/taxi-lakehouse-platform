"""Record GraphQL verification of Dagster code location status and exposed asset keys."""

from __future__ import annotations

import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT_FILE = ROOT / "results/phase4_code_location_check.json"

QUERY = """
query CodeLocationCheck {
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
              assetNodes {
                assetKey {
                  path
                }
                description
                isPartitioned
              }
            }
          }
          ... on PythonError {
            message
            className
            stack
          }
        }
      }
    }
    ... on PythonError {
      message
      className
      stack
    }
  }
}
"""


def main() -> int:
    req = urllib.request.Request(
        "http://localhost:3000/graphql",
        data=json.dumps({"query": QUERY}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req) as resp:
        res = json.loads(resp.read().decode("utf-8"))

    workspace = res.get("data", {}).get("workspaceOrError", {})
    location_entries = workspace.get("locationEntries", [])

    entry = location_entries[0] if location_entries else {}
    load_status = entry.get("loadStatus")
    loc_or_error = entry.get("locationOrLoadError", {})
    typename = loc_or_error.get("__typename")

    asset_keys = []
    if typename == "RepositoryLocation":
        for repo in loc_or_error.get("repositories", []):
            for node in repo.get("assetNodes", []):
                path = node.get("assetKey", {}).get("path", [])
                asset_keys.append("/".join(path))

    passed = (load_status == "LOADED" and typename == "RepositoryLocation" and len(asset_keys) >= 15)

    out = {
        "status": "passed" if passed else "failed",
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "endpoint": "http://localhost:3000/graphql",
        "location_name": entry.get("name"),
        "load_status": load_status,
        "location_type": typename,
        "has_load_errors": (typename != "RepositoryLocation"),
        "asset_keys_count": len(asset_keys),
        "asset_keys": sorted(asset_keys),
        "raw_response": res,
    }

    OUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    OUT_FILE.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {OUT_FILE}")
    print(f"Code location: {entry.get('name')}, Status: {load_status}, Asset count: {len(asset_keys)}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
