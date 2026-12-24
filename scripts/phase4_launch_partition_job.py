import json, sys, urllib.request
job, partition = sys.argv[1:3]
tags = json.loads(sys.argv[3]) if len(sys.argv) > 3 else {}
payload = {"selector": {"repositoryLocationName":"taxi_pipeline","repositoryName":"__repository__","jobName":job},
           "executionMetadata":{"tags":[{"key":"dagster/partition","value":partition}]+[{"key":k,"value":v} for k,v in tags.items()]}}
body=json.dumps({"query":'mutation($p:ExecutionParams!){launchRun(executionParams:$p){__typename ... on LaunchRunSuccess{run{runId status}} ... on RunConfigValidationInvalid{errors{message}} ... on PythonError{message}}}',"variables":{"p":payload}}).encode()
req=urllib.request.Request('http://localhost:3000/graphql',data=body,headers={'Content-Type':'application/json'})
result=json.loads(urllib.request.urlopen(req,timeout=30).read())
if result.get('errors'): raise RuntimeError(result['errors'])
launch=result['data']['launchRun']
if launch['__typename']!='LaunchRunSuccess': raise RuntimeError(launch)
out={'run_id':launch['run']['runId'],'status':launch['run']['status'],'job':job,'partition':partition,'tags':tags}
print(json.dumps(out,separators=(',',':')))
