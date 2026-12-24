$output = & docker compose config --quiet 2>&1
$exitCode = $LASTEXITCODE
$text = $output -join [Environment]::NewLine
New-Item -ItemType Directory -Path "results" -Force | Out-Null
$result = [pscustomobject]@{
    command = "docker compose config --quiet"
    exit_code = $exitCode
    output = $text
}
$result | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath "results/compose_config_validation.json" -Encoding utf8
$result | ConvertTo-Json
if ($exitCode -ne 0) { exit $exitCode }
