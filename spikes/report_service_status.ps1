param([string]$OutputPath = "docs/component_status.json")
$ErrorActionPreference = 'Stop'
$names = docker ps -a --filter 'name=spikes-' --format '{{.Names}}'
if ($LASTEXITCODE -ne 0) { throw 'docker ps failed' }
$result = foreach ($name in $names) {
    $raw = docker inspect $name
    if ($LASTEXITCODE -ne 0) { throw "docker inspect failed for $name" }
    $item = ($raw -join "`n") | ConvertFrom-Json | Select-Object -First 1
    $health = $null
    if ($item.State.Health) { $health = $item.State.Health.Status }
    [pscustomobject]@{
        container = $item.Name.TrimStart('/')
        image = $item.Config.Image
        state = $item.State.Status
        health = $health
        memory_limit_bytes = $item.HostConfig.Memory
    }
}
$json = $result | ConvertTo-Json -Depth 5
Set-Content -LiteralPath $OutputPath -Value $json -Encoding utf8
$json
