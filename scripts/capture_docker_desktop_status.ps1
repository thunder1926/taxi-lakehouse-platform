$desktopProcesses = @(Get-Process -Name 'Docker Desktop' -ErrorAction SilentlyContinue)
$versionOutput = & docker version 2>&1
$exitCode = $LASTEXITCODE
$versionText = $versionOutput -join [Environment]::NewLine
$result = [pscustomobject]@{
    captured_at = (Get-Date).ToString('o')
    docker_desktop_running = ($desktopProcesses.Count -gt 0)
    docker_desktop_process_count = $desktopProcesses.Count
    docker_version_exit_code = $exitCode
    server_section_present = ($versionText -match '(?m)^Server:')
    docker_version_output = $versionText
}
New-Item -ItemType Directory -Path "results" -Force | Out-Null
$result | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath "results/docker_desktop_status.json" -Encoding utf8
$result | Select-Object captured_at,docker_desktop_running,docker_version_exit_code,server_section_present | ConvertTo-Json
