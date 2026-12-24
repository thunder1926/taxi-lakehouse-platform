$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$PSNativeCommandUseErrorActionPreference = $false
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$expectedRows = 2964624
$progressPath = Join-Path $root "results/phase3_bronze_progress.jsonl"
if (Test-Path -LiteralPath $progressPath) { Remove-Item -LiteralPath $progressPath }
$previousProgressFile = $env:QUERY_PROGRESS_FILE
$env:QUERY_PROGRESS_FILE = "/workspace/results/phase3_bronze_progress.jsonl"
$result = [ordered]@{ status = "running"; started_at_utc = [DateTime]::UtcNow.ToString("o"); expected_rows = $expectedRows; progress_samples = 0 }
function Invoke-Docker([string[]]$Arguments) {
    # Compose's progress stream is written to stderr. Capture both streams
    # through Start-Process to avoid PowerShell turning native stderr into an
    # exception before the exit code can be inspected.
    $stdoutPath = Join-Path $env:TEMP ("phase3-docker-" + [guid]::NewGuid().ToString("N") + ".out")
    $stderrPath = "$stdoutPath.err"
    $process = Start-Process -FilePath "docker" -ArgumentList $Arguments -NoNewWindow -Wait -PassThru -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
    $code = $process.ExitCode
    $stdoutText = if (Test-Path -LiteralPath $stdoutPath) { Get-Content -LiteralPath $stdoutPath -Raw } else { "" }
    $stderrText = if (Test-Path -LiteralPath $stderrPath) { Get-Content -LiteralPath $stderrPath -Raw } else { "" }
    $text = "$stdoutText`n$stderrText"
    Remove-Item -LiteralPath $stdoutPath, $stderrPath -Force -ErrorAction SilentlyContinue
    if ($code -ne 0) { throw "docker $($Arguments -join ' ') exited $code`: $text" }
    return $text
}
function Get-KafkaOffsets {
    $raw = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092", "--topic", "taxi.trips.raw", "--time", "-1")
    $offsets = @{}
    foreach ($line in $raw -split "`n") { if ($line -match "taxi\.trips\.raw:(\d+):(\d+)") { $offsets[$Matches[1]] = [int64]$Matches[2] } }
    if ($offsets.Count -eq 0) { throw "Kafka end-offset measurement collected zero partition samples" }
    return $offsets
}
try {
    $result.stream_state_before_load = (Invoke-Docker @("ps", "--filter", "name=${project}-bronze-stream-1", "--format", "{{.Status}}")).Trim()
    $result.producer_result_files_before = @(
        Get-ChildItem -LiteralPath (Join-Path $root "results") -Filter "producer_*.json" |
        Where-Object { (Get-Content -LiteralPath $_.FullName -Raw | ConvertFrom-Json).rows_sent -eq $expectedRows } |
        Select-Object -ExpandProperty Name
    )
    $result.topic_end_offsets_before_stream = Get-KafkaOffsets
    $result.topic_offset_count = [int64](($result.topic_end_offsets_before_stream.Values | Measure-Object -Sum).Sum)
    $result.topic_partition_count = $result.topic_end_offsets_before_stream.Count
    if ($result.topic_partition_count -ne 3) { throw "Expected three Kafka partitions before stream start, observed $($result.topic_partition_count)" }
    if ($result.topic_offset_count -ne $expectedRows) { throw "Expected exactly $expectedRows full-month Kafka records; observed $($result.topic_offset_count)" }
    $result.drain_started_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.stream_up_output = Invoke-Docker @("compose", "--profile", "ingest", "up", "-d", "bronze-stream")
    $deadline = [DateTime]::UtcNow.AddMinutes(30)
    $caughtUp = $false
    while ([DateTime]::UtcNow -lt $deadline) {
        if (Test-Path -LiteralPath $progressPath) {
            $lines = @(Get-Content -LiteralPath $progressPath | Where-Object { $_ })
            $result.progress_samples = $lines.Count
            foreach ($line in $lines) {
                try { $event = $line | ConvertFrom-Json } catch { continue }
                $end = $event.sources[0].endOffset.'taxi.trips.raw'
                if ($null -eq $end) { continue }
                $matchesEnd = $true
                foreach ($partition in $result.topic_end_offsets_before_stream.Keys) {
                    if ([int64]$end.$partition -lt $result.topic_end_offsets_before_stream[$partition]) { $matchesEnd = $false }
                }
                if ($matchesEnd) { $caughtUp = $true; break }
            }
        }
        if ($caughtUp) { break }
        Start-Sleep -Seconds 5
    }
    if ($result.progress_samples -eq 0) { throw "Full-month Spark progress sampler collected zero samples" }
    if (-not $caughtUp) { throw "Timed out after 30 minutes waiting for Spark progress to reach Kafka end offsets" }
    $result.drain_finished_at_utc = [DateTime]::UtcNow.ToString("o")
    $result.drain_seconds = [math]::Round(([DateTime]::Parse($result.drain_finished_at_utc) - [DateTime]::Parse($result.drain_started_at_utc)).TotalSeconds, 3)
    $result.last_progress_event = ($lines | Select-Object -Last 1 | ConvertFrom-Json | Select-Object timestamp, batchId, numInputRows)
    $result.status = "stream_caught_up"
} catch {
    $result.status = "failed"
    $result.error = $_.Exception.Message
    $result.error_script_stack = $_.ScriptStackTrace
} finally {
    try {
        $result.stop_stream_output = Invoke-Docker @("compose", "--profile", "ingest", "stop", "--timeout", "90", "bronze-stream")
        $result.stream_stopped_for_dbt = $true
    } catch { $result.stream_stop_error = $_.Exception.Message; $result.stream_stopped_for_dbt = $false }
    if ($null -eq $previousProgressFile) { Remove-Item Env:QUERY_PROGRESS_FILE -ErrorAction SilentlyContinue } else { $env:QUERY_PROGRESS_FILE = $previousProgressFile }
    $result.finished_at_utc = [DateTime]::UtcNow.ToString("o")
    $result | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $root "results/phase3_bronze_load_runtime.json") -Encoding utf8
}
Get-Content -LiteralPath (Join-Path $root "results/phase3_bronze_load_runtime.json")
if ($result.status -eq "failed") { exit 2 }

$verifyArgs = @(
    "-NoProfile", "-File", "scripts/run_spark_job.ps1", "scripts/verify_bronze.py",
    "--stage", "clean_rerun", "--expected-rows", "$expectedRows",
    "--expected-distinct-event-ids", "$expectedRows", "--expected-rejects", "0",
    "--source-start-row", "0", "--source-rows", "$expectedRows", "--sample-size", "200",
    "--standalone-result", "--result-file", "/workspace/results/phase3_bronze_full_month_verify.json"
)
$verifyStdout = Join-Path $env:TEMP ("phase3-verify-" + [guid]::NewGuid().ToString("N") + ".out")
$verifyStderr = "$verifyStdout.err"
$verifyProcess = Start-Process -FilePath "powershell" -ArgumentList $verifyArgs -NoNewWindow -Wait -PassThru -RedirectStandardOutput $verifyStdout -RedirectStandardError $verifyStderr
$verifyCode = $verifyProcess.ExitCode
$verifyOutput = @()
if (Test-Path -LiteralPath $verifyStdout) { $verifyOutput += Get-Content -LiteralPath $verifyStdout }
if (Test-Path -LiteralPath $verifyStderr) { $verifyOutput += Get-Content -LiteralPath $verifyStderr }
Remove-Item -LiteralPath $verifyStdout, $verifyStderr -Force -ErrorAction SilentlyContinue
$verifyPath = Join-Path $root "results/phase3_bronze_full_month_verify.json"
$verify = if (Test-Path -LiteralPath $verifyPath) { Get-Content -LiteralPath $verifyPath -Raw | ConvertFrom-Json } else { $null }
$summary = [pscustomobject]@{
    status = if ($verifyCode -eq 0 -and $verify.status -eq "passed" -and $result.status -eq "stream_caught_up") { "passed" } else { "failed" }
    source = "data/raw/yellow_tripdata_2024-01.parquet"
    producer_result_files = $result.producer_result_files_before
    expected_source_rows = $expectedRows
    kafka_record_count = $result.topic_offset_count
    kafka_partition_count = $result.topic_partition_count
    drain_seconds = $result.drain_seconds
    progress_samples = $result.progress_samples
    invariants = $verify
    verification_exit_code = $verifyCode
    verification_output_tail = (($verifyOutput | Select-Object -Last 30) -join "`n")
    stream_stopped_while_dbt_runs = $result.stream_stopped_for_dbt
}
$summary | ConvertTo-Json -Depth 12 | Set-Content -LiteralPath (Join-Path $root "results/phase3_bronze_full_month.json") -Encoding utf8
Get-Content -LiteralPath (Join-Path $root "results/phase3_bronze_full_month.json")
if ($summary.status -ne "passed") { exit 2 }
