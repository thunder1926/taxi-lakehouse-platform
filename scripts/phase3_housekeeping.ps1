$ErrorActionPreference = "Stop"
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Invoke-DockerText([string[]]$Arguments) {
    $output = & docker @Arguments 2>&1
    if ($LASTEXITCODE -ne 0) { throw "docker $($Arguments -join ' ') failed ($LASTEXITCODE): $output" }
    return ($output -join "`n")
}

$before = Invoke-DockerText @("ps", "-a", "--format", "{{json .}}")
$beforeRows = @($before -split "`n" | Where-Object { $_ } | ForEach-Object { $_ | ConvertFrom-Json })
$diskBefore = Invoke-DockerText @("system", "df")
$drive = Get-PSDrive -Name D
$removed = @()
foreach ($name in @("${project}-init-1", "${project}-s3-config-1", "${project}-checkpoint-init-1")) {
    $inspect = & docker inspect $name 2>$null
    if ($LASTEXITCODE -eq 0) {
        $container = ($inspect | ConvertFrom-Json)[0]
        if ($container.State.Status -eq "exited") {
            $removeOutput = Invoke-DockerText @("rm", $name)
            $removed += [pscustomobject]@{ name = $name; output = $removeOutput }
        }
    }
}
$after = Invoke-DockerText @("ps", "-a", "--format", "{{json .}}")
$afterRows = @($after -split "`n" | Where-Object { $_ } | ForEach-Object { $_ | ConvertFrom-Json })
$result = [pscustomobject]@{
    status = "completed"
    captured_at = [DateTime]::UtcNow.ToString("o")
    docker_ps_a_before = $beforeRows
    stopped_containers_removed = $removed
    docker_ps_a_after = $afterRows
    docker_system_df_before = $diskBefore
    project_drive = [pscustomobject]@{ name = "D"; free_bytes_before_cleanup = [int64]$drive.Free; used_bytes_before_cleanup = [int64]$drive.Used }
    volumes_removed = $false
}
$path = Join-Path $root "results/phase3_docker_disk.json"
$result | ConvertTo-Json -Depth 12 | Set-Content -LiteralPath $path -Encoding utf8
Get-Content -LiteralPath $path
