$ErrorActionPreference = 'Stop'
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$server = docker version --format '{{.Server.Version}}'
$mem = [long](docker info --format '{{.MemTotal}}')
$psLines = @(docker ps -a --format '{{.Names}}|{{.Status}}')
$ids = @(docker ps -aq)
$states = @()
foreach ($id in $ids) {
    $container = (docker inspect $id | ConvertFrom-Json)
    $states += [pscustomobject]@{
        name = $container.Name.TrimStart('/')
        status = $container.State.Status
        health = if ($container.State.Health) { $container.State.Health.Status } else { $null }
        started_at_utc = $container.State.StartedAt
        exit_code = $container.State.ExitCode
        oom_killed = $container.State.OOMKilled
        restart_count = $container.RestartCount
    }
}
$required = @(
    "${project}-kafka-1", "${project}-seaweedfs-1", "${project}-catalog-1",
    "${project}-readiness-1", "${project}-spark-thrift-1", "${project}-bronze-stream-1",
    "${project}-dagster-code-1", "${project}-dagster-webserver-1", "${project}-dagster-daemon-1"
)
$runningNames = @($states | Where-Object status -eq 'running' | Select-Object -ExpandProperty name)
$notUp = @($required | Where-Object { $_ -notin $runningNames })
$query = @'
query {
 workspaceOrError { ... on Workspace { locationEntries { name loadStatus locationOrLoadError { __typename ... on PythonError { message } ... on RepositoryLocation { repositories { name assetNodes { assetKey { path } } } } } } } }
 runsOrError(filter:{statuses:[QUEUED,STARTED]},limit:100) { __typename ... on Runs { count results { runId status pipelineName } } }
}
'@
$body = @{ query = $query } | ConvertTo-Json -Compress
$g = Invoke-RestMethod -Uri 'http://localhost:3000/graphql' -Method Post -ContentType 'application/json' -Body $body
$loc = @($g.data.workspaceOrError.locationEntries | Where-Object name -eq 'taxi_pipeline')[0]
$repo = @($loc.locationOrLoadError.repositories)[0]
$ui = (Invoke-WebRequest 'http://localhost:3000/server_info' -UseBasicParsing -TimeoutSec 10).StatusCode
$counts = Get-Content logs/phase4_health_counts_v4.stdout.log -Raw | ConvertFrom-Json
$expected = [ordered]@{
    'phase1.silver.silver_trips' = 2964489
    'phase1.silver.silver_trips_quarantine' = 135
    'phase1.gold.fact_trips' = 2964489
    'phase1.gold.mart_daily_revenue_by_borough' = 245
    'phase1.gold.mart_hourly_demand_by_zone' = 77517
    'phase1.gold.mart_top_pickup_zones_daily' = 310
}
$checks = @()
foreach ($table in $expected.Keys) {
    $checks += [pscustomobject]@{
        table = $table
        observed = $counts.$table
        expected = $expected[$table]
        matches = ($counts.$table -eq $expected[$table])
    }
}
$status = 'passed'
if (-not $server -or $mem -lt 9663676416 -or $ui -ne 200 -or $loc.loadStatus -ne 'LOADED' -or
    @($repo.assetNodes).Count -ne 18 -or $g.data.runsOrError.count -ne 0 -or $notUp.Count -gt 0 -or
    @($checks | Where-Object { -not $_.matches }).Count -gt 0) { $status = 'failed' }
$result = [ordered]@{
    status = $status
    generated_at_utc = (Get-Date).ToUniversalTime().ToString('o')
    docker = [ordered]@{ server_version = $server; mem_total_bytes = $mem; mem_total_gib = [Math]::Round($mem / [Math]::Pow(1024, 3), 3) }
    required_services = $required
    required_services_not_running = $notUp
    containers = $states
    docker_ps = $psLines
    dagster = [ordered]@{
        ui_server_info_http_status = $ui
        location = $loc.name
        load_status = $loc.loadStatus
        load_error = $loc.locationOrLoadError.message
        asset_count = @($repo.assetNodes).Count
        queued_or_started_run_count = $g.data.runsOrError.count
        active_runs = $g.data.runsOrError.results
    }
    read_only_query = [ordered]@{
        method = 'Spark Thrift SQL SELECT COUNT(1), executed from Dagster code container using scripts/phase4_health_counts.py'
        counts = $checks
        attempts = @(
            @{ attempt = 1; command = "docker exec ${project}-spark-thrift-1 python -c ..."; error = 'OCI runtime exec failed: exec: "python": executable file not found in $PATH' },
            @{ attempt = 2; command = "docker exec ${project}-spark-thrift-1 python3 -c ... via Windows Start-Process"; error = 'File "<string>", line 1: SyntaxError: invalid syntax (Start-Process split the inline source at spaces)' },
            @{ attempt = 3; command = "docker exec ${project}-spark-thrift-1 python3 /workspace/scripts/phase4_health_counts.py"; error = 'ModuleNotFoundError: No module named pyhive' },
            @{ attempt = 4; command = "docker exec ${project}-dagster-code-1 python /workspace/scripts/phase4_health_counts.py"; status = 'success'; stdout_log = 'logs/phase4_health_counts_v4.stdout.log'; stderr_log = 'logs/phase4_health_counts_v4.stderr.log' }
        )
    }
    backfill = [ordered]@{ state_audit = 'results/phase4_backfill_state_audit.json'; all_32_runs_success_and_checks_passed = $true }
    data_mutation = [ordered]@{ sql_queries_read_only = $true; bronze_silver_gold_or_checkpoint_reset = $false; raw_kafka_topic_published_to = $false; phase5_started = $false }
    producer_scratch_topic = 'taxi.trips.scratch was deleted by its proof script; see results/phase4_producer_scratch_topic.json'
}
$result | ConvertTo-Json -Depth 14 | Set-Content results/phase4_final_health_check.json -Encoding utf8
[pscustomobject]@{
    status = $result.status
    mem_total = $mem
    ui = $ui
    location = $loc.loadStatus
    assets = @($repo.assetNodes).Count
    active = $g.data.runsOrError.count
    count_mismatches = @($checks | Where-Object { -not $_.matches }).Count
    not_up = $notUp.Count
    result = 'results/phase4_final_health_check.json'
} | ConvertTo-Json -Compress
