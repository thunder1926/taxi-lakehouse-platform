"""Query Dagster GraphQL and persist evidence that the asset is loaded."""
import json
from pathlib import Path
import requests

url = "http://127.0.0.1:3000/graphql"
query = "query { __schema { queryType { fields { name } } } }"
response = requests.post(url, json={"query": query}, timeout=20)
response.raise_for_status()
schema = response.json()
if schema.get("errors"):
    raise RuntimeError(json.dumps(schema["errors"], indent=2))
fields = [item["name"] for item in schema["data"]["__schema"]["queryType"]["fields"]]
graph_response = requests.post(
    url, json={"query": "query { assetNodes { assetKey { path } } }"}, timeout=20
)
graph_response.raise_for_status()
graph = graph_response.json()
if graph.get("errors"):
    raise RuntimeError(json.dumps(graph["errors"], indent=2))
asset_keys = [node["assetKey"]["path"] for node in graph["data"]["assetNodes"]]
summary = {"query_field_present": "assetNodes" in fields,
           "asset_keys_rendered_by_graphql": asset_keys,
           "yellow_trip_profile_present": ["yellow_trip_profile"] in asset_keys}
Path(__file__).resolve().parents[1].joinpath("docs", "dagster_asset_graph.json").write_text(
    json.dumps(summary, indent=2), encoding="utf-8"
)
print(json.dumps(summary, indent=2))
assert summary["yellow_trip_profile_present"]
