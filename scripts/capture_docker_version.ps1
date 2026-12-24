$output = & docker version 2>&1
$exitCode = $LASTEXITCODE
$text = $output -join [Environment]::NewLine
New-Item -ItemType Directory -Path "results" -Force | Out-Null
Set-Content -LiteralPath "results/docker_version.txt" -Value $text -Encoding utf8
$hasServer = $text -match '(?m)^Server:'
$result = [pscustomobject]@{
    command = "docker version"
    exit_code = $exitCode
    server_section_present = $hasServer
    output_file = "results/docker_version.txt"
}
$result | ConvertTo-Json | Set-Content -LiteralPath "results/docker_version.json" -Encoding utf8
$result | ConvertTo-Json
if ($exitCode -ne 0) { exit $exitCode }
