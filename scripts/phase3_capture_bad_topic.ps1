$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$describe = docker exec ${project}-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic taxi.trips.raw 2>&1
if ($LASTEXITCODE -ne 0) { throw "Kafka describe failed: $describe" }
$offsetText = docker exec ${project}-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic taxi.trips.raw --time -1 2>&1
if ($LASTEXITCODE -ne 0) { throw "Kafka offsets failed: $offsetText" }
$offsets = @()
foreach ($line in $offsetText) { if ($line -match "taxi\.trips\.raw:(\d+):(\d+)") { $offsets += [pscustomobject]@{ partition = [int]$Matches[1]; end_offset = [int64]$Matches[2] } } }
if ($offsets.Count -eq 0) { throw "Kafka offset capture collected zero partitions" }
$producer = docker ps --filter name=producer-run-decc05fed621 --format '{{.ID}} {{.Status}} {{.Names}}'
$result = [pscustomobject]@{ status = "invalid_in_progress_attempt"; captured_at_utc = [DateTime]::UtcNow.ToString("o"); topic_description = $describe -join "`n"; topic_end_offsets = $offsets; producer_container_state = @($producer); reason = "The producer ran while asynchronous topic deletion was pending, and the topic was auto-created with one partition instead of the required three. The stream was stopped, so these rows are not in Bronze." }
$result | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $root "results/phase3_bad_topic_attempt.json") -Encoding utf8
Get-Content -LiteralPath (Join-Path $root "results/phase3_bad_topic_attempt.json")
