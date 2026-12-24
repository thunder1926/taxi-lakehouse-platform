$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$result = [ordered]@{ status = "running"; started_at_utc = [DateTime]::UtcNow.ToString("o"); samples = @() }
function Invoke-Docker([string[]]$Arguments) {
    $output = & docker @Arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw "docker $($Arguments -join ' ') exited $LASTEXITCODE`: $($output -join "`n")" }
    return ($output -join "`n")
}
function Get-KafkaOffsets {
    $raw = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092", "--topic", "taxi.trips.raw", "--time", "-1")
    $offsets = @{}
    foreach ($line in $raw -split "`n") { if ($line -match "taxi\.trips\.raw:(\d+):(\d+)") { $offsets[$Matches[1]] = [int64]$Matches[2] } }
    if ($offsets.Count -eq 0) { throw "Kafka offset sampler collected zero partition samples" }
    return $offsets
}
function Get-CheckpointOffsets {
    $files = Invoke-Docker @("exec", "${project}-bronze-stream-1", "bash", "-lc", "find /checkpoints/bronze/offsets -maxdepth 1 -type f")
    $batch = @($files -split "`n" | ForEach-Object { if ($_ -match "/(\d+)$") { [int]$Matches[1] } } | Sort-Object -Descending | Select-Object -First 1)
    if ($batch.Count -eq 0) { return $null }
    $content = Invoke-Docker @("exec", "${project}-bronze-stream-1", "cat", "/checkpoints/bronze/offsets/$($batch[0])")
    $lines = @($content -split "`n")
    $offsets = ($lines[-1] | ConvertFrom-Json).'taxi.trips.raw'
    return [pscustomobject]@{ batch = $batch[0]; offsets = $offsets }
}
try {
    $before = Get-KafkaOffsets
    $result.kafka_offsets_before = $before
    $result.marker_publish_started_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.producer_output = Invoke-Docker @("compose", "--profile", "tools", "run", "--rm", "producer", "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", "5000", "--max-rows", "1", "--start-row", "100001", "--end-row", "100002", "--bootstrap-servers", "kafka:29092", "--topic", "taxi.trips.raw")
    $after = Get-KafkaOffsets
    $result.kafka_offsets_after_publish = $after
    $changed = @($after.Keys | Where-Object { $after[$_] -eq ($before[$_] + 1) })
    if ($changed.Count -ne 1) { throw "Expected one marker offset increment, observed partitions=$($changed -join ',')" }
    $partition = [int]$changed[0]
    $offset = [int64]$before[[string]$partition]
    $result.marker_kafka_coordinate = [pscustomobject]@{ partition = $partition; offset = $offset }
    $deadline = [DateTime]::UtcNow.AddMinutes(10)
    $caughtUp = $false
    while ([DateTime]::UtcNow -lt $deadline) {
        $checkpoint = Get-CheckpointOffsets
        if ($null -eq $checkpoint) { throw "Checkpoint sampler collected zero offset files" }
        $result.samples += [pscustomobject]@{ sampled_at_utc = [DateTime]::UtcNow.ToString("o"); batch = $checkpoint.batch; offsets = $checkpoint.offsets }
        $caughtUp = $true
        foreach ($p in $after.Keys) { if ([int64]$checkpoint.offsets.$p -lt $after[$p]) { $caughtUp = $false } }
        if ($caughtUp) { break }
        Start-Sleep -Seconds 3
    }
    if ($result.samples.Count -eq 0) { throw "Checkpoint sampler collected zero samples" }
    if (-not $caughtUp) { throw "Timed out after 10 minutes waiting for checkpoint offsets to reach Kafka end offsets" }
    $result.checkpoint_reached_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.seconds_from_marker_publish_to_checkpoint = [math]::Round(([DateTime]::Parse($result.checkpoint_reached_at_utc) - [DateTime]::Parse($result.marker_publish_started_at_utc)).TotalSeconds, 3)
    $result.status = "passed"
} catch {
    $result.status = "failed"
    $result.error = $_.Exception.Message
} finally {
    $result.finished_at_utc = [DateTime]::UtcNow.ToString("o")
    $result | ConvertTo-Json -Depth 12 | Set-Content -LiteralPath (Join-Path $root "results/phase3_checkpoint_marker_after_restart.json") -Encoding utf8
}
Get-Content -LiteralPath (Join-Path $root "results/phase3_checkpoint_marker_after_restart.json")
if ($result.status -ne "passed") { exit 2 }
