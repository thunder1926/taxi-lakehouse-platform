$ErrorActionPreference = 'Stop'
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$root = (Get-Location).Path
$resultPath = Join-Path $root 'results/phase5_health_check.json'
$required = @("${project}-kafka-1","${project}-seaweedfs-1","${project}-catalog-1","${project}-readiness-1","${project}-spark-thrift-1","${project}-bronze-stream-1","${project}-dagster-code-1","${project}-dagster-webserver-1","${project}-dagster-daemon-1")
$containers = @()
foreach ($id in @(docker ps -aq)) {
  $raw = docker inspect $id
  if ($LASTEXITCODE -ne 0) { throw "docker inspect failed for $id" }
  $c = ($raw | ConvertFrom-Json)[0]
  $containers += [pscustomobject]@{name=$c.Name.TrimStart('/');status=$c.State.Status;health=if($c.State.Health){$c.State.Health.Status}else{$null};restart_count=$c.RestartCount;oom_killed=$c.State.OOMKilled;exit_code=$c.State.ExitCode}
}
$running = @($containers | Where-Object status -eq 'running' | Select-Object -ExpandProperty name)
$notUp = @($required | Where-Object { $_ -notin $running })
$ui = (Invoke-WebRequest 'http://localhost:3000/server_info' -UseBasicParsing -TimeoutSec 10).StatusCode
$query = @'
query {
 workspaceOrError { ... on Workspace { locationEntries { name loadStatus locationOrLoadError { __typename ... on PythonError { message } ... on RepositoryLocation { repositories { name assetNodes { assetKey { path } } } } } } } }
 runsOrError(filter:{statuses:[QUEUED,STARTED]},limit:100) { __typename ... on Runs { count results { runId status pipelineName } } }
}
'@
$body = @{query=$query} | ConvertTo-Json -Compress
$g = Invoke-RestMethod -Uri 'http://localhost:3000/graphql' -Method Post -ContentType 'application/json' -Body $body
$loc = @($g.data.workspaceOrError.locationEntries | Where-Object name -eq 'taxi_pipeline')[0]
$repo = @($loc.locationOrLoadError.repositories)[0]
$countRaw = docker exec ${project}-dagster-code-1 python /workspace/scripts/phase4_health_counts.py
if ($LASTEXITCODE -ne 0) { throw 'read-only Spark Thrift count query failed' }
$counts = $countRaw | ConvertFrom-Json
$expected = [ordered]@{'phase1.silver.silver_trips'=2964489;'phase1.silver.silver_trips_quarantine'=135;'phase1.gold.fact_trips'=2964489;'phase1.gold.mart_daily_revenue_by_borough'=245;'phase1.gold.mart_hourly_demand_by_zone'=77517;'phase1.gold.mart_top_pickup_zones_daily'=310}
$checks = @()
foreach($table in $expected.Keys){$checks += [pscustomobject]@{table=$table;observed=$counts.$table;expected=$expected[$table];matches=($counts.$table -eq $expected[$table])}}
$status = 'passed'
if ($ui -ne 200 -or $loc.loadStatus -ne 'LOADED' -or @($repo.assetNodes).Count -ne 19 -or $g.data.runsOrError.count -ne 0 -or $notUp.Count -gt 0 -or @($checks | Where-Object {-not $_.matches}).Count -gt 0) { $status='failed' }
$result = [ordered]@{status=$status;checked_at_utc=(Get-Date).ToUniversalTime().ToString('o');docker_server_version=(docker version --format '{{.Server.Version}}');docker_mem_total_bytes=[long](docker info --format '{{.MemTotal}}');required_services=$required;required_services_not_running=$notUp;containers=$containers;dagster=[ordered]@{ui_http_status=$ui;location=$loc.name;load_status=$loc.loadStatus;load_error=$loc.locationOrLoadError.message;asset_key_count=@($repo.assetNodes).Count;active_runs=$g.data.runsOrError.count;active_run_results=$g.data.runsOrError.results};row_count_query='SELECT count(1) only; no checksum queries';counts=$checks}
$result | ConvertTo-Json -Depth 12 | Set-Content -LiteralPath $resultPath -Encoding utf8
[pscustomobject]@{status=$status;services_not_up=$notUp.Count;ui=$ui;location=$loc.loadStatus;asset_keys=@($repo.assetNodes).Count;active_runs=$g.data.runsOrError.count;count_mismatches=@($checks|Where-Object{-not $_.matches}).Count;result='results/phase5_health_check.json'}|ConvertTo-Json -Compress
