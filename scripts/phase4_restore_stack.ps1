$ErrorActionPreference = 'Stop'
docker compose --profile base --profile ingest --profile orchestrate up -d --no-build --wait --wait-timeout 240
exit $LASTEXITCODE
