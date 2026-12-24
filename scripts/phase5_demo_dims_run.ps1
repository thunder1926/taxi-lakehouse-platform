$ErrorActionPreference = 'Stop'
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
docker exec ${project}-dagster-code-1 python /workspace/scripts/phase5_run_demo_dbt.py dimensions
exit $LASTEXITCODE
