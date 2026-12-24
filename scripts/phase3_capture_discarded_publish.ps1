$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$offsetText = docker exec ${project}-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic taxi.trips.raw --time -1
if ($LASTEXITCODE -ne 0) { throw "Kafka offset capture failed: $offsetText" }
$offsets = @()
foreach ($line in $offsetText) { if ($line -match "taxi\.trips\.raw:(\d+):(\d+)") { $offsets += [pscustomobject]@{ partition = [int]$Matches[1]; end_offset = [int64]$Matches[2] } } }
if ($offsets.Count -eq 0) { throw "Kafka offset capture collected zero partition samples" }
$producer = docker ps -a --filter name=producer-run-b7ed43ccf3c6 --format '{{.ID}} {{.Status}} {{.Names}}'
$result = [pscustomobject]@{ status = "discarded_partial_attempt"; captured_at_utc = [DateTime]::UtcNow.ToString("o"); producer_container_state = @($producer); topic_end_offsets = $offsets; reason = "The first full-month publish was interrupted after a marker probe was accidentally run against the same topic. The topic will be recreated before the clean publish; the ingest stream is stopped, so this topic content has not been written to Bronze." }
$result | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $root "results/phase3_partial_publish_abort.json") -Encoding utf8
Get-Content -LiteralPath (Join-Path $root "results/phase3_partial_publish_abort.json")
