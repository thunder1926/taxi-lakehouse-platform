param([Parameter(Mandatory = $true)][ValidateSet(1, 2)][int]$RunNumber)
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$resultPath = Join-Path $root "results/phase3_checkpoint_marker_restart_$RunNumber.json"
if (Test-Path -LiteralPath $resultPath) { throw "Refusing to overwrite $resultPath" }
$oldProgressFile = $env:QUERY_PROGRESS_FILE
$env:QUERY_PROGRESS_FILE = "/tmp/phase3_checkpoint_marker_$RunNumber.jsonl"
$result = [ordered]@{
    status = "running"
    run_number = $RunNumber
    started_at_utc = [DateTime]::UtcNow.ToString("o")
    shared_progress_file_used = $false
    checkpoint_samples = @()
}

function Invoke-Docker([string[]]$Arguments) {
    $stdoutPath = Join-Path $env:TEMP ("phase3-checkpoint-docker-" + [guid]::NewGuid().ToString("N") + ".out")
    $stderrPath = Join-Path $env:TEMP ("phase3-checkpoint-docker-" + [guid]::NewGuid().ToString("N") + ".err")
    $quotedArguments = @($Arguments | ForEach-Object {
        $argument = [string]$_
        if ($argument -match '\s') { '"' + $argument.Replace('"', '\"') + '"' } else { $argument }
    })
    $process = Start-Process -FilePath "docker" -ArgumentList ($quotedArguments -join " ") -NoNewWindow -Wait -PassThru -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
    $code = $process.ExitCode
    $stdout = if (Test-Path -LiteralPath $stdoutPath) { Get-Content -LiteralPath $stdoutPath -Raw } else { "" }
    $stderr = if (Test-Path -LiteralPath $stderrPath) { Get-Content -LiteralPath $stderrPath -Raw } else { "" }
    Remove-Item -LiteralPath $stdoutPath, $stderrPath -Force -ErrorAction SilentlyContinue
    $combined = $stdout + "`n" + $stderr
    if ($code -ne 0) { throw "docker $($Arguments -join ' ') exited $code`: $combined" }
    return $combined
}
function Get-KafkaOffsets {
    $errors = [System.Collections.Generic.List[string]]::new()
    for ($attempt = 1; $attempt -le 30; $attempt++) {
        try {
            $raw = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092", "--topic", "taxi.trips.raw", "--time", "-1")
            $offsets = @{}
            foreach ($line in $raw -split "`n") {
                if ($line -match "taxi\.trips\.raw:(\d+):(\d+)") { $offsets[$Matches[1]] = [int64]$Matches[2] }
            }
            if ($offsets.Count -gt 0) { return $offsets }
            $errors.Add("attempt $attempt returned zero partition offsets: $raw")
        } catch {
            $errors.Add("attempt $attempt failed: $($_.Exception.Message)")
        }
        Start-Sleep -Seconds 2
    }
    if ($errors.Count -eq 0) { throw "Kafka end-offset measurement collected zero partition samples" }
    throw "Kafka end-offset measurement collected zero partition samples after 30 attempts: $($errors -join ' | ')"
}
function Wait-ForSparkDriver([DateTime]$RequestedAtUtc, [int]$TimeoutSeconds = 300) {
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        $logs = Invoke-Docker @("logs", "${project}-bronze-stream-1")
        if ($logs -match "Successfully started service 'sparkDriver'") {
            return [math]::Round(([DateTime]::UtcNow - $RequestedAtUtc).TotalSeconds, 3)
        }
        Start-Sleep -Seconds 2
    }
    throw "Spark driver startup log was not observed within $TimeoutSeconds seconds"
}
function Get-LatestCommittedCheckpoint {
    $batchText = Invoke-Docker @("exec", "${project}-bronze-stream-1", "bash", "-lc", "find /checkpoints/bronze/commits -maxdepth 1 -type f -printf '%f\n' | sort -n | tail -1")
    $batchText = $batchText.Trim()
    if (-not $batchText) { return $null }
    $batch = 0
    if (-not [int]::TryParse($batchText, [ref]$batch)) { throw "Unparseable latest checkpoint commit file: $batchText" }
    $offsetText = Invoke-Docker @("exec", "${project}-bronze-stream-1", "cat", "/checkpoints/bronze/offsets/$batch")
    $line = @($offsetText -split "`n" | Where-Object { $_.Trim() } | Select-Object -Last 1)
    if ($line.Count -eq 0) { throw "Checkpoint offset file for committed batch $batch contains zero data lines" }
    $document = $line[0] | ConvertFrom-Json
    $sourceOffsets = $document.'taxi.trips.raw'
    if ($null -eq $sourceOffsets -or @($sourceOffsets.PSObject.Properties).Count -eq 0) {
        throw "Checkpoint committed-offset sample for batch $batch contains zero Kafka partitions"
    }
    return [pscustomobject]@{ batch = $batch; offsets = $sourceOffsets }
}

try {
    $warmupRequested = [DateTime]::UtcNow
    $result.warmup_start_requested_at_utc = $warmupRequested.ToString("o")
    $result.warmup_up_output = Invoke-Docker @("compose", "--profile", "ingest", "up", "-d", "bronze-stream")
    $result.warmup_startup_seconds = Wait-ForSparkDriver $warmupRequested
    $result.warmup_driver_ready_at_utc = [DateTime]::UtcNow.ToString("o")

    $result.down_started_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.down_output = Invoke-Docker @("compose", "--profile", "ingest", "down")
    $result.checkpoint_volume_retained = (Invoke-Docker @("volume", "inspect", "${project}_bronze-checkpoints", "--format", "{{.Name}}")).Trim()
    $result.base_up_output = Invoke-Docker @("compose", "up", "-d")
    $restartRequested = [DateTime]::UtcNow
    $result.restart_up_requested_at_utc = $restartRequested.ToString("o")
    $result.ingest_up_output = Invoke-Docker @("compose", "--profile", "ingest", "up", "-d", "bronze-stream")
    $result.restart_startup_seconds = Wait-ForSparkDriver $restartRequested
    $result.restart_driver_ready_at_utc = [DateTime]::UtcNow.ToString("o")

    $before = Get-KafkaOffsets
    $result.kafka_end_offsets_before_marker = $before
    $result.marker_publish_started_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.marker_publish_output = Invoke-Docker @("compose", "--profile", "tools", "run", "--rm", "--no-deps", "producer", "--file", "/data/yellow_tripdata_2024-01.parquet", "--rate", "5000", "--max-rows", "1", "--start-row", "100001", "--end-row", "100002", "--bootstrap-servers", "kafka:29092", "--topic", "taxi.trips.raw")
    $after = Get-KafkaOffsets
    $result.kafka_end_offsets_after_marker = $after
    $changed = @($after.Keys | Where-Object { $after[$_] -eq ($before[$_] + 1) })
    $unexpected = @($after.Keys | Where-Object { $after[$_] -lt $before[$_] -or $after[$_] -gt ($before[$_] + 1) })
    if ($changed.Count -ne 1 -or $unexpected.Count -gt 0) {
        throw "Expected exactly one Kafka offset increment for marker; changed_partitions=$($changed -join ',') unexpected_partitions=$($unexpected -join ',')"
    }
    $partition = [int]$changed[0]
    $markerOffset = [int64]$before[[string]$partition]
    $result.marker_kafka_coordinate = [pscustomobject]@{ topic = "taxi.trips.raw"; partition = $partition; offset = $markerOffset }

    $deadline = [DateTime]::UtcNow.AddMinutes(10)
    $caughtUp = $false
    while ([DateTime]::UtcNow -lt $deadline) {
        $checkpoint = Get-LatestCommittedCheckpoint
        if ($null -ne $checkpoint) {
            $sample = [ordered]@{ sampled_at_utc = [DateTime]::UtcNow.ToString("o"); committed_batch = $checkpoint.batch; committed_offsets = $checkpoint.offsets }
            $result.checkpoint_samples += [pscustomobject]$sample
            $caughtUp = $true
            foreach ($p in $after.Keys) {
                $committed = $checkpoint.offsets.PSObject.Properties[$p]
                if ($null -eq $committed -or [int64]$committed.Value -lt $after[$p]) { $caughtUp = $false }
            }
            if ($caughtUp) { break }
        }
        Start-Sleep -Seconds 3
    }
    if ($result.checkpoint_samples.Count -eq 0) { throw "Checkpoint committed-offset measurement collected zero samples" }
    if (-not $caughtUp) { throw "Timed out after 10 minutes waiting for committed checkpoint offsets to reach Kafka end offsets" }
    $result.checkpoint_reached_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.seconds_from_marker_publish_to_checkpoint = [math]::Round(([DateTime]::Parse($result.checkpoint_reached_at_utc) - [DateTime]::Parse($result.marker_publish_started_at_utc)).TotalSeconds, 3)
    $result.latest_committed_batch = ($result.checkpoint_samples[-1]).committed_batch
    $result.coordinate_check_result_file = "results/phase3_checkpoint_marker_coordinate_$RunNumber.json"
    $checkOutput = & powershell -NoProfile -File scripts/run_spark_job.ps1 scripts/phase3_check_checkpoint_marker.py --partition $partition --offset $markerOffset --output "/workspace/$($result.coordinate_check_result_file)" 2>&1
    $result.coordinate_check_exit_code = $LASTEXITCODE
    if ($result.coordinate_check_exit_code -ne 0) { throw "Bronze coordinate verification failed (exit $($result.coordinate_check_exit_code)): $($checkOutput -join "`n")" }
    $result.coordinate_check = Get-Content -LiteralPath (Join-Path $root $result.coordinate_check_result_file) -Raw | ConvertFrom-Json
    if ($result.coordinate_check.bronze_rows_at_coordinate -ne 1) { throw "Expected one Bronze row at marker Kafka coordinate; observed $($result.coordinate_check.bronze_rows_at_coordinate)" }
    $result.status = "passed"
} catch {
    $result.status = "failed"
    $result.error = $_.Exception.Message
    try { $result.stream_logs_tail = (Invoke-Docker @("logs", "--tail", "100", "${project}-bronze-stream-1")) } catch { $result.stream_logs_error = $_.Exception.Message }
} finally {
    $result.finished_at_utc = [DateTime]::UtcNow.ToString("o")
    $result | ConvertTo-Json -Depth 14 | Set-Content -LiteralPath $resultPath -Encoding utf8
    if ($null -eq $oldProgressFile) { Remove-Item Env:QUERY_PROGRESS_FILE -ErrorAction SilentlyContinue } else { $env:QUERY_PROGRESS_FILE = $oldProgressFile }
}
Get-Content -LiteralPath $resultPath
if ($result.status -ne "passed") { exit 2 }
