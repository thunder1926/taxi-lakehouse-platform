$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$PSNativeCommandUseErrorActionPreference = $false
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$result = [ordered]@{ status = "running"; started_at_utc = [DateTime]::UtcNow.ToString("o"); delete_poll_samples = 0 }
function Invoke-Docker([string[]]$Arguments) {
    $output = & docker @Arguments 2>&1
    $code = $LASTEXITCODE
    if ($code -ne 0) { throw "docker $($Arguments -join ' ') exited $code`: $($output -join "`n")" }
    return ($output -join "`n")
}
try {
    $activeProducers = Invoke-Docker @("ps", "--filter", "name=producer-run", "--format", "{{.ID}} {{.Names}}")
    if ($activeProducers.Trim()) { throw "Producer container is still active; refusing topic reset: $activeProducers" }
    $result.delete_output = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--delete", "--topic", "taxi.trips.raw")
    $deadline = [DateTime]::UtcNow.AddMinutes(5)
    $gone = $false
    while ([DateTime]::UtcNow -lt $deadline) {
        $list = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--list")
        $result.delete_poll_samples++
        if ($result.delete_poll_samples -eq 0) { throw "Topic deletion poll collected zero samples" }
        if (($list -split "`n") -notcontains "taxi.trips.raw") { $gone = $true; break }
        Start-Sleep -Seconds 3
    }
    if ($result.delete_poll_samples -eq 0) { throw "Topic deletion poll collected zero samples" }
    if (-not $gone) { throw "Kafka topic remained after 5 minutes" }
    $result.create_output = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--create", "--topic", "taxi.trips.raw", "--partitions", "3", "--replication-factor", "1")
    $result.describe_output = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--describe", "--topic", "taxi.trips.raw")
    if ($result.describe_output -notmatch "PartitionCount:\s*3") { throw "Recreated topic does not have exactly three partitions: $($result.describe_output)" }
    $offsetText = Invoke-Docker @("exec", "${project}-kafka-1", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092", "--topic", "taxi.trips.raw", "--time", "-1")
    $offsets = @()
    foreach ($line in $offsetText -split "`n") { if ($line -match "taxi\.trips\.raw:(\d+):(\d+)") { $offsets += [pscustomobject]@{ partition = [int]$Matches[1]; end_offset = [int64]$Matches[2] } } }
    if ($offsets.Count -ne 3) { throw "Expected three starting Kafka offset samples, observed $($offsets.Count)" }
    if (@($offsets | Where-Object { $_.end_offset -ne 0 }).Count -gt 0) { throw "Recreated topic has non-zero starting offsets: $($offsets | ConvertTo-Json -Compress)" }
    $result.start_offsets = $offsets
    $result.status = "passed"
} catch {
    $result.status = "failed"
    $result.error = $_.Exception.Message
} finally {
    $result.finished_at_utc = [DateTime]::UtcNow.ToString("o")
    $result | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $root "results/phase3_topic_reset.json") -Encoding utf8
}
Get-Content -LiteralPath (Join-Path $root "results/phase3_topic_reset.json")
if ($result.status -ne "passed") { exit 2 }
