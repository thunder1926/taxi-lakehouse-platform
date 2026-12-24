param(
  [Parameter(Mandatory=$true)][string]$PassCase,
  [Parameter(Mandatory=$true)][string]$BlockedCase
)
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$ErrorActionPreference = 'Stop'
docker exec ${project}-dagster-code-1 python /workspace/scripts/phase5_injection_dagster.py --pass-case $PassCase --blocked-case $BlockedCase
exit $LASTEXITCODE
