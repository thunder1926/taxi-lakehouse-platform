param(
    [Parameter(Mandatory = $true)][string]$ResultName,
    [switch]$FullRefresh
)
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$resultPath = Join-Path $root "results/$ResultName.json"
$stopFile = Join-Path $root "results/$ResultName.stop"
$logPath = Join-Path $root "logs/$ResultName.log"
if (Test-Path -LiteralPath $stopFile) { Remove-Item -LiteralPath $stopFile }
if (Test-Path -LiteralPath $resultPath) { throw "Refusing to overwrite existing result file $resultPath" }
$result = [ordered]@{ status = "running"; started_at_utc = [DateTime]::UtcNow.ToString("o"); command = "docker compose --profile transform run --rm dbt build --no-use-colors" }
$memoryJob = $null
function Invoke-DockerCaptured([string[]]$Arguments) {
    $stdoutPath = Join-Path $env:TEMP ("phase3-dbt-docker-" + [guid]::NewGuid().ToString("N") + ".out")
    $stderrPath = "$stdoutPath.err"
    $process = Start-Process -FilePath "docker" -ArgumentList $Arguments -NoNewWindow -Wait -PassThru -RedirectStandardOutput $stdoutPath -RedirectStandardError $stderrPath
    $stdoutText = if (Test-Path -LiteralPath $stdoutPath) { Get-Content -LiteralPath $stdoutPath -Raw } else { "" }
    $stderrText = if (Test-Path -LiteralPath $stderrPath) { Get-Content -LiteralPath $stderrPath -Raw } else { "" }
    Remove-Item -LiteralPath $stdoutPath, $stderrPath -Force -ErrorAction SilentlyContinue
    return [pscustomobject]@{ exit_code = $process.ExitCode; output = "$stdoutText`n$stderrText" }
}
try {
    $thriftStart = Invoke-DockerCaptured @("compose", "--profile", "transform", "up", "-d", "spark-thrift")
    $result.thrift_start_output = $thriftStart.output
    $result.thrift_start_exit_code = $thriftStart.exit_code
    if ($result.thrift_start_exit_code -ne 0) { throw "Spark Thrift startup failed (exit $($result.thrift_start_exit_code)): $($result.thrift_start_output)" }
    $memoryJob = Start-Job -ArgumentList $stopFile -ScriptBlock {
        param($StopPath)
        $items = [System.Collections.Generic.List[object]]::new()
        $errors = [System.Collections.Generic.List[string]]::new()
        do {
            $raw = & docker stats --no-stream --format '{{json .}}' 2>&1
            $code = $LASTEXITCODE
            if ($code -ne 0) {
                $errors.Add("docker stats exited $code`: $($raw -join ' ')")
            } else {
                foreach ($line in $raw) {
                    if (-not "$line".Trim()) { continue }
                    try {
                        $sample = "$line" | ConvertFrom-Json
                        $name = [string]$sample.Name
                        if ($name.StartsWith("${project}-")) {
                            $items.Add([pscustomobject]@{ sampled_at_utc = [DateTime]::UtcNow.ToString("o"); container = $name; memory_usage = [string]$sample.MemUsage; memory_limit = [string]$sample.MemPerc; cpu_percent = [string]$sample.CPUPerc })
                        }
                    } catch { $errors.Add("invalid docker stats JSON: $line") }
                }
            }
            Start-Sleep -Seconds 1
        } while (-not (Test-Path -LiteralPath $StopPath))
        if ($items.Count -eq 0) { throw "Container memory sampler collected zero samples" }
        [pscustomobject]@{ samples = @($items); errors = @($errors) }
    }
    $dbtArgs = @("compose", "--profile", "transform", "run", "--rm", "dbt", "build")
    if ($FullRefresh) { $dbtArgs += "--full-refresh" }
    $dbtArgs += "--no-use-colors"
    $result.command = "docker " + ($dbtArgs -join " ")
    $buildRun = Invoke-DockerCaptured $dbtArgs
    $buildOutput = @($buildRun.output -split "`r?`n")
    $buildExit = $buildRun.exit_code
    $buildOutput | Set-Content -LiteralPath $logPath -Encoding utf8
    $result.dbt_build_exit_code = $buildExit
    $result.dbt_output_tail = @($buildOutput | Select-Object -Last 80 | ForEach-Object { "$_" })
} catch {
    $result.status = "failed"
    $result.error = $_.Exception.Message
} finally {
    New-Item -ItemType File -Path $stopFile -Force | Out-Null
    if ($null -ne $memoryJob) {
        Wait-Job -Job $memoryJob -Timeout 30 | Out-Null
        $memoryOutput = Receive-Job -Job $memoryJob -ErrorAction SilentlyContinue
        $memoryState = $memoryJob.State
        Remove-Job -Job $memoryJob -Force -ErrorAction SilentlyContinue
        $result.memory_sampler_state = $memoryState
        if ($memoryOutput) {
            $memoryData = $memoryOutput | Select-Object -Last 1
            $result.memory_samples = @($memoryData.samples)
            $result.memory_sampler_errors = @($memoryData.errors)
        } else {
            $result.memory_samples = @()
            $result.memory_sampler_errors = @("Container memory sampler returned no result")
        }
    } else {
        $result.memory_samples = @()
        $result.memory_sampler_errors = @("Container memory sampler did not start")
    }
    Remove-Item -LiteralPath $stopFile -ErrorAction SilentlyContinue
}

$samples = @($result.memory_samples)
if ($samples.Count -eq 0) {
    $result.status = "failed"
    $result.memory_sample_error = "Container memory sampler collected zero samples"
} else {
    $perContainer = @()
    foreach ($group in ($samples | Group-Object container)) {
        $parsed = @()
        foreach ($sample in $group.Group) {
            if ($sample.memory_usage -match '^\s*([0-9.]+)\s*([kMGT]?i?B|B)\s*/\s*') {
                $value = [double]$Matches[1]
                $unit = $Matches[2]
                $factor = switch ($unit) { 'B' { 1 } 'kB' { 1000 } 'MB' { 1000000 } 'GB' { 1000000000 } 'KiB' { 1024 } 'MiB' { 1048576 } 'GiB' { 1073741824 } 'TiB' { 1099511627776 } default { throw "Unsupported Docker memory unit $unit" } }
                $parsed += [pscustomobject]@{ bytes = [int64][math]::Round($value * $factor); sample = $sample }
            }
        }
        if ($parsed.Count -eq 0) { throw "Memory measurement for $($group.Name) contains zero parseable samples" }
        $peak = $parsed | Sort-Object bytes -Descending | Select-Object -First 1
        $perContainer += [pscustomobject]@{ container = $group.Name; sample_count = $parsed.Count; peak_bytes = $peak.bytes; peak_usage = $peak.sample.memory_usage; peak_sampled_at_utc = $peak.sample.sampled_at_utc; memory_limit_percent_at_peak = $peak.sample.memory_limit }
    }
    $overallPeak = $perContainer | Sort-Object peak_bytes -Descending | Select-Object -First 1
    $result.memory_summary = [pscustomobject]@{ sample_count = $samples.Count; per_container_peaks = $perContainer; peak_container = $overallPeak.container; peak_memory_bytes = $overallPeak.peak_bytes; peak_memory_usage = $overallPeak.peak_usage; sampling_errors = @($result.memory_sampler_errors) }
    if ($result.status -eq "running") { $result.status = if ($result.dbt_build_exit_code -eq 0) { "completed" } else { "failed" } }
}

$runResultsPath = Join-Path $root "dbt/target/run_results.json"
if (Test-Path -LiteralPath $runResultsPath) {
    $runResults = Get-Content -LiteralPath $runResultsPath -Raw | ConvertFrom-Json
    $entries = @($runResults.results)
    $result.dbt_run_results_path = "dbt/target/run_results.json"
    $result.dbt_summary = [pscustomobject]@{
        models = @($entries | Where-Object { $_.unique_id -like "model.*" }).Count
        tests = @($entries | Where-Object { $_.unique_id -like "test.*" -or $_.unique_id -like "unit_test.*" }).Count
        generic_and_singular_tests = @($entries | Where-Object { $_.unique_id -like "test.*" }).Count
        unit_tests = @($entries | Where-Object { $_.unique_id -like "unit_test.*" }).Count
        seeds = @($entries | Where-Object { $_.unique_id -like "seed.*" }).Count
        pass_count = @($entries | Where-Object { $_.status -in @("pass", "success") }).Count
        fail_count = @($entries | Where-Object { $_.status -in @("fail", "error") }).Count
        test_pass_count = @($entries | Where-Object { ($_.unique_id -like "test.*" -or $_.unique_id -like "unit_test.*") -and $_.status -eq "pass" }).Count
        test_fail_count = @($entries | Where-Object { ($_.unique_id -like "test.*" -or $_.unique_id -like "unit_test.*") -and $_.status -in @("fail", "error") }).Count
        model_pass_count = @($entries | Where-Object { $_.unique_id -like "model.*" -and $_.status -eq "success" }).Count
        model_fail_count = @($entries | Where-Object { $_.unique_id -like "model.*" -and $_.status -in @("fail", "error") }).Count
        per_node_timing = @($entries | ForEach-Object { [pscustomobject]@{ unique_id = $_.unique_id; status = $_.status; execution_time_seconds = $_.execution_time; message = $_.message } })
    }
} else {
    $result.run_results_missing = $true
}
$result.log_path = "logs/$ResultName.log"
$result.finished_at_utc = [DateTime]::UtcNow.ToString("o")
$result | ConvertTo-Json -Depth 14 | Set-Content -LiteralPath $resultPath -Encoding utf8
Get-Content -LiteralPath $resultPath
if ($result.status -eq "failed") { exit 2 }
