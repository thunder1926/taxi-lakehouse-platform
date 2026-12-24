$ErrorActionPreference = "Stop"
$docker = docker info --format '{{json .}}' | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "docker info failed" }
$compose = docker compose --profile ingest --profile tools --profile validation --profile dbt config --format json | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw "docker compose config failed" }
$cpu = (Get-CimInstance Win32_Processor | Measure-Object -Property NumberOfLogicalProcessors -Sum).Sum
$ram = (Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory
$limits = [ordered]@{}
foreach ($service in $compose.services.PSObject.Properties) {
    if ($service.Value.mem_limit) { $limits[$service.Name] = $service.Value.mem_limit }
}
$result = [ordered]@{
    captured_at = (Get-Date).ToUniversalTime().ToString("o")
    host_logical_cpu_cores = $cpu
    host_installed_ram_bytes = $ram
    docker_engine_cpu_cores = $docker.NCPU
    docker_engine_memory_bytes = $docker.MemTotal
    docker_engine_os = $docker.OperatingSystem
    docker_compose_service_memory_limits = $limits
}
New-Item -ItemType Directory -Force results | Out-Null
$result | ConvertTo-Json -Depth 6 | Set-Content -Encoding utf8 results/phase2_machine_spec.json
Get-Content results/phase2_machine_spec.json
