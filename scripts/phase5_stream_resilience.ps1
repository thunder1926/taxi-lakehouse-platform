$ErrorActionPreference = 'Continue'
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
if (Get-Variable PSNativeCommandUseErrorActionPreference -ErrorAction SilentlyContinue) { $PSNativeCommandUseErrorActionPreference = $false }
$repo = (Get-Location).Path
$resultPath = Join-Path $repo 'results/phase5_stream_resilience.json'
$container = "${project}-bronze-stream-1"
$events = [System.Collections.Generic.List[object]]::new()
function Stamp { (Get-Date).ToUniversalTime().ToString('o') }
function InspectBronze { $raw = docker inspect $container 2>&1; if ($LASTEXITCODE -ne 0) { throw 'docker inspect failed for bronze-stream' }; ($raw | ConvertFrom-Json)[0] }
function LogTail { (docker logs --tail 500 --timestamps $container 2>&1 | Out-String) }
function AddEvent($name,$details) { $events.Add([pscustomobject]@{time_utc=(Stamp);event=$name;details=$details}) }
$firstAttempt = Get-Content (Join-Path $repo 'results/phase5_stream_resilience_attempt1.json') -Raw | ConvertFrom-Json
$secondAttempt = Get-Content (Join-Path $repo 'results/phase5_stream_resilience_attempt2.json') -Raw | ConvertFrom-Json
$preFixLines = @($firstAttempt.pre_fix_unknown_host_lines)
$priorCount = $firstAttempt.prior_container_restart_count
$proof = [ordered]@{started_at_utc=(Stamp);prior_container_restart_count=$priorCount;pre_fix_unknown_host_lines=$preFixLines;previous_harness_attempts=@([ordered]@{result='results/phase5_stream_resilience_attempt1.json';error=$firstAttempt.error},[ordered]@{result='results/phase5_stream_resilience_attempt2.json';error=$secondAttempt.error});events=$events;outage_restart_count_before=$null;outage_restart_count_after=$null;outage_seconds_observed=0;outage_attempt_lines=@();dependencies_ready_line=$null;spark_start_evidence=@();checkpoint_files=@();healthy=$false;error=$null}
try {
  $st = InspectBronze
  if ($st.State.Status -ne 'running') { throw "updated bronze-stream is not running before outage: $($st.State.Status)" }
  $logsBefore = LogTail
  $initialReady = @($logsBefore -split "`r?`n" | Where-Object { $_ -match 'dependencies ready after' })
  if ($initialReady.Count -eq 0) { throw 'updated bronze-stream has no initial dependencies-ready log line' }
  AddEvent 'updated_container_ready_before_outage' ([ordered]@{restart_count=$st.RestartCount;entrypoint=$st.Config.Entrypoint;ready_line=$initialReady[-1].Trim()})
  $proof.outage_restart_count_before = $st.RestartCount
  docker compose stop catalog 2>&1 | Out-Null
  if ($LASTEXITCODE -ne 0) { throw 'docker compose stop catalog failed' }
  AddEvent 'catalog_stopped' @{}
  docker compose --profile ingest restart bronze-stream 2>&1 | Out-Null
  if ($LASTEXITCODE -ne 0) { throw 'docker compose restart bronze-stream failed' }
  AddEvent 'bronze_restarted_during_catalog_outage' @{}
  $outageStart = Get-Date
  while ($true) {
    $st = InspectBronze
    $proof.outage_seconds_observed = [math]::Round(((Get-Date) - $outageStart).TotalSeconds,1)
    if ($st.State.Status -ne 'running') { throw "bronze-stream exited during dependency outage: $($st.State.Status) exit=$($st.State.ExitCode)" }
    if ($st.RestartCount -ne $proof.outage_restart_count_before) { throw "RestartCount changed during outage: $($proof.outage_restart_count_before) -> $($st.RestartCount)" }
    $tail = docker logs --since 8s --timestamps $container 2>&1 | Out-String
    $proof.outage_attempt_lines += @($tail -split "`r?`n" | Where-Object { $_ -match 'dependency attempt' })
    if ($proof.outage_seconds_observed -ge 90) { break }
    Start-Sleep -Seconds 5
  }
  $proof.outage_restart_count_after = (InspectBronze).RestartCount
  if ($proof.outage_attempt_lines.Count -eq 0) { throw 'no dependency retry attempts were logged during the outage' }
  if ($proof.outage_seconds_observed -lt 90) { throw "outage observation ended early at $($proof.outage_seconds_observed) seconds" }
  AddEvent 'outage_observed_90s' ([ordered]@{seconds=$proof.outage_seconds_observed;restart_count=$proof.outage_restart_count_after;attempt_count=$proof.outage_attempt_lines.Count})
  docker compose start catalog 2>&1 | Out-Null
  if ($LASTEXITCODE -ne 0) { throw 'docker compose start catalog failed' }
  AddEvent 'catalog_started' @{}
  $initialReadyCount = $initialReady.Count
  $recoveryDeadline = (Get-Date).ToUniversalTime().AddMinutes(10)
  $allLogs = ''
  $readyLine = $null
  while ((Get-Date).ToUniversalTime() -lt $recoveryDeadline) {
    $allLogs = LogTail
    $readyLines = @($allLogs -split "`r?`n" | Where-Object { $_ -match 'dependencies ready after' })
    if ($readyLines.Count -gt $initialReadyCount) { $readyLine = $readyLines[-1]; break }
    $st = InspectBronze
    if ($st.State.Status -ne 'running') { throw "bronze-stream exited after catalog start: $($st.State.Status) exit=$($st.State.ExitCode)" }
    Start-Sleep -Seconds 5
  }
  if (-not $readyLine) { throw 'wrapper did not report a new dependencies-ready line after catalog start' }
  $proof.dependencies_ready_line = $readyLine.Trim()
  $allLines = @($allLogs -split "`r?`n")
  $readyIndex = [Array]::FindLastIndex([string[]]$allLines,[Predicate[string]]{param($line) $line -match 'dependencies ready after'})
  $recoveryLines = @($allLines | Select-Object -Skip ($readyIndex + 1))
  $sparkPattern = 'Starting new streaming query|Started query|Streaming query|MicroBatchExecution|TriggerExecutor|Starting job|SparkContext|Spark application|ApplicationMaster'
  $sparkDeadline = (Get-Date).ToUniversalTime().AddSeconds(120)
  while ((Get-Date).ToUniversalTime() -lt $sparkDeadline) {
    $allLogs = LogTail
    $allLines = @($allLogs -split "`r?`n")
    $readyIndex = [Array]::FindLastIndex([string[]]$allLines,[Predicate[string]]{param($line) $line -match 'dependencies ready after'})
    $recoveryLines = @($allLines | Select-Object -Skip ($readyIndex + 1))
    $proof.spark_start_evidence = @($recoveryLines | Where-Object { $_ -match $sparkPattern } | Select-Object -Last 12)
    if ($proof.spark_start_evidence.Count -gt 0) { break }
    $st = InspectBronze
    if ($st.State.Status -ne 'running') { throw "bronze-stream exited while Spark was starting: $($st.State.Status) exit=$($st.State.ExitCode)" }
    Start-Sleep -Seconds 5
  }
  if ($proof.spark_start_evidence.Count -eq 0) { throw 'no Spark query startup log evidence found after dependency readiness' }
  $st = InspectBronze
  if ($st.State.Status -ne 'running' -or $st.State.OOMKilled) { throw 'bronze-stream is not healthy after recovery' }
  $newErrors = @($recoveryLines | Where-Object { $_ -match 'Exception|ERROR|Caused by:|Terminated with exception' })
  if ($newErrors.Count -gt 0) { throw "error log lines remain after recovery: $($newErrors -join ' | ')" }
  $proof.checkpoint_files = @(docker exec $container /bin/bash -lc 'find /checkpoints/bronze -type f | head -n 8' 2>&1)
  if ($LASTEXITCODE -ne 0 -or $proof.checkpoint_files.Count -eq 0) { throw 'checkpoint volume is not readable or contains no checkpoint files' }
  $proof.healthy = $true
  AddEvent 'recovered_and_running' ([ordered]@{restart_count=$st.RestartCount;oom_killed=$st.State.OOMKilled;spark_start_evidence_count=$proof.spark_start_evidence.Count;checkpoint_files=$proof.checkpoint_files})
} catch { $proof.error = $_.Exception.Message; AddEvent 'failed" $proof.error } finally {
  $catalogStatus = docker inspect ${project}-catalog-1 --format "{{.State.Status}}' 2>$null
  if ($catalogStatus -ne 'running') { docker compose start catalog 2>&1 | Out-Null; if ($LASTEXITCODE -eq 0) { AddEvent 'catalog_restored_in_finally' @{} } }
  $proof.completed_at_utc = Stamp
  $proof.status = if ($proof.error) { 'failed' } else { 'passed' }
  $proof.final_inspect = try { $x=InspectBronze; [ordered]@{restart_count=$x.RestartCount;status=$x.State.Status;exit_code=$x.State.ExitCode;oom_killed=$x.State.OOMKilled} } catch { @{error=$_.Exception.Message} }
  $proof | ConvertTo-Json -Depth 9 | Set-Content -LiteralPath $resultPath -Encoding utf8
}
if ($proof.error) { Write-Output "FAILED: $($proof.error)"; exit 1 }
Write-Output "resilience proof saved; outage=$($proof.outage_seconds_observed)s; RestartCount=$($proof.outage_restart_count_before)->$($proof.outage_restart_count_after); healthy=$($proof.healthy)"
