import json, time, urllib.request

def gql(query, variables=None):
    body = json.dumps({"query": query, "variables": variables or {}}).encode()
    req = urllib.request.Request("http://localhost:3000/graphql", data=body,
        headers={"Content-Type": "application/json"})
    result = json.loads(urllib.request.urlopen(req, timeout=30).read())
    if result.get("errors"):
        raise RuntimeError(result["errors"])
    return result["data"]

launch = gql('mutation($p:ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId status}} ... on PythonError{message}}}', {
    "p": {"selector": {"repositoryLocationName": "taxi_pipeline", "repositoryName": "__repository__", "jobName": "marts_job"}, "executionMetadata": {"tags": []}}
})["launchRun"]
if launch["__typename"] != "LaunchRunSuccess":
    raise RuntimeError(launch)
run_id = launch["run"]["runId"]
print("LAUNCHED " + run_id, flush=True)
query = 'query($id:ID!){runOrError(runId:$id){... on Run{runId status startTime endTime assetMaterializations{assetKey{path}}}}}'
while True:
    time.sleep(10)
    run = gql(query, {"id": run_id})["runOrError"]
    if run["status"] in ("SUCCESS", "FAILURE", "CANCELED"):
        result = {"status": "passed" if run["status"] == "SUCCESS" else "failed", "run": run}
        with open("results/phase4_marts_materialization.json", "w", encoding="utf-8") as f:
            json.dump(result, f, indent=2)
            f.write("\n")
        print(json.dumps(result, separators=(",", ":")), flush=True)
        break
