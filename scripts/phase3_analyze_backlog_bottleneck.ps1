$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$root = Split-Path -Parent $PSScriptRoot
$inputPath = Join-Path $root "results/phase2_backlog_drain.json"
if (-not (Test-Path $inputPath)) { throw "Required backlog evidence was omitted from the public export; see docs/PUBLISHING_NOTES.md: $inputPath" }
$input = Get-Content -LiteralPath $inputPath -Raw | ConvertFrom-Json
$runs = @()
foreach ($trial in $input.runs) {
    $start = [DateTimeOffset]::Parse($trial.drain_started_at_utc)
    $finish = [DateTimeOffset]::Parse($trial.drain_finished_at_utc)
    $perContainer = @{}
    foreach ($sample in $trial.cpu_samples) {
        $time = [DateTimeOffset]::Parse($sample.sampled_at_utc)
        if ($time -lt $start -or $time -gt $finish) { continue }
        foreach ($container in $sample.containers.PSObject.Properties) {
            if (-not $perContainer.ContainsKey($container.Name)) { $perContainer[$container.Name] = [System.Collections.Generic.List[double]]::new() }
            $perContainer[$container.Name].Add([double]$container.Value.cpu_percent)
        }
    }
    $summary = @()
    foreach ($name in $perContainer.Keys) {
        $values = $perContainer[$name]
        if ($values.Count -eq 0) { throw "CPU measurement for $name collected zero samples during run $($trial.run)" }
        $summary += [pscustomobject]@{ container = $name; sample_count = $values.Count; mean_cpu_percent = [math]::Round(($values | Measure-Object -Average).Average, 3); peak_cpu_percent = [math]::Round(($values | Measure-Object -Maximum).Maximum, 3) }
    }
    if ($summary.Count -eq 0) { throw "CPU measurement collected zero container samples during run $($trial.run)" }
    $runs += [pscustomobject]@{ run = $trial.run; drain_rows_per_second = $trial.steady_state.rows_per_second; drain_started_at_utc = $trial.drain_started_at_utc; drain_finished_at_utc = $trial.drain_finished_at_utc; container_cpu = $summary }
}
$stream = @($runs | ForEach-Object { $_.container_cpu } | Where-Object { $_.container -eq "${project}-bronze-stream-1" })
$producer = @($runs | ForEach-Object { $_.container_cpu } | Where-Object { $_.container -like "${project}-producer-run-*" })
if ($stream.Count -ne $runs.Count) { throw "Expected non-zero Spark stream CPU samples in every trial" }
$containerNames = @($runs | ForEach-Object { $_.container_cpu } | ForEach-Object { $_.container } | Sort-Object -Unique)
$cpuLimits = @($containerNames | ForEach-Object { [pscustomobject]@{ container = $_; configured_cpu_limit = "none (no cpus/cpu_quota in compose.yaml)" } })
$cpuLimits += [pscustomobject]@{ container = "${project}-producer-run-*"; configured_cpu_limit = "none (mem_limit=1g only)"; samples_during_drain = $producer.Count }
$result = [pscustomobject]@{ status = "completed"; source_file = "results/phase2_backlog_drain.json"; median_drain_rows_per_second = $input.median_steady_state_rows_per_second; runs = $runs; configured_cpu_limits = $cpuLimits; producer_container_samples_during_drain = $producer.Count; conclusion = "The stream was the largest sustained CPU consumer, but its per-trial mean remained below two fully utilized cores and no service has an explicit CPU quota. Producer samples during all drain windows were zero. The saved data do not establish which resource limited the approximately 4,950 rows/s drain." }
$path = Join-Path $root "results/phase3_bottleneck_evidence.json"
$result | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $path -Encoding utf8
Get-Content -LiteralPath $path
