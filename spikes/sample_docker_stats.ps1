param(
    [int]$Seconds = 45,
    [int]$IntervalSeconds = 1,
    [string]$CsvPath = "docs/docker_stats_samples.csv",
    [string]$SummaryPath = "docs/resource_peak.json"
)
$ErrorActionPreference = 'Stop'

function ConvertTo-Bytes([string]$Value) {
    if ($Value -notmatch '^([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)$') {
        throw "Unrecognized Docker memory value: $Value"
    }
    $number = [double]$matches[1]
    $unit = $matches[2].ToUpperInvariant()
    $factor = switch ($unit) {
        'B' { 1 }
        'KB' { 1000 }
        'KIB' { 1024 }
        'MB' { 1000 * 1000 }
        'MIB' { 1024 * 1024 }
        'GB' { 1000 * 1000 * 1000 }
        'GIB' { 1024 * 1024 * 1024 }
        'TB' { 1000 * 1000 * 1000 * 1000 }
        'TIB' { 1024 * 1024 * 1024 * 1024 }
        default { throw "Unrecognized Docker memory unit: $unit" }
    }
    return [long]($number * $factor)
}

$samples = [System.Collections.Generic.List[object]]::new()
$start = Get-Date
$deadline = $start.AddSeconds($Seconds)
while ((Get-Date) -lt $deadline) {
    $stamp = (Get-Date).ToString('o')
    $lines = docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.MemPerc}}'
    if ($LASTEXITCODE -ne 0) { throw 'docker stats --no-stream failed' }
    foreach ($line in $lines) {
        $parts = $line -split '\|'
        if ($parts.Count -ne 3 -or $parts[0] -notlike 'spikes-*') { continue }
        $usage = $parts[1] -split '\s*/\s*'
        $samples.Add([pscustomobject]@{
            timestamp = $stamp
            container = $parts[0]
            current_bytes = ConvertTo-Bytes $usage[0]
            limit_bytes = ConvertTo-Bytes $usage[1]
            mem_percent = [double]($parts[2].TrimEnd('%'))
            mem_usage = $parts[1]
        })
    }
    Start-Sleep -Seconds $IntervalSeconds
}

$sampleRows = @($samples)
$sampleRows | Export-Csv -LiteralPath $CsvPath -NoTypeInformation -Encoding utf8
$containerPeaks = @($sampleRows | Group-Object container | ForEach-Object {
    $rows = @($_.Group)
    [pscustomobject]@{
        container = $_.Name
        peak_current_bytes = [long](($rows | Measure-Object current_bytes -Maximum).Maximum)
        configured_limit_bytes = [long]$rows[0].limit_bytes
        peak_sample = ($rows | Sort-Object current_bytes -Descending | Select-Object -First 1).mem_usage
    }
})
$limitsBytes = [long](($containerPeaks | Measure-Object configured_limit_bytes -Sum).Sum)
$peaksSumBytes = [long](($containerPeaks | Measure-Object peak_current_bytes -Sum).Sum)
$simultaneousPeaks = @($sampleRows | Group-Object timestamp | ForEach-Object {
    [long](($_.Group | Measure-Object current_bytes -Sum).Sum)
})
$peakConcurrentBytes = [long](($simultaneousPeaks | Measure-Object -Maximum).Maximum)
$dockerMemoryBytes = [long](docker info --format '{{.MemTotal}}')
if ($LASTEXITCODE -ne 0) { throw 'docker info --format {{.MemTotal}} failed' }
$end = Get-Date
$result = [pscustomobject]@{
    sample_start = $start.ToString('o')
    sample_end = $end.ToString('o')
    sample_duration_seconds = [math]::Round(($end - $start).TotalSeconds, 3)
    sample_count = $sampleRows.Count
    containers = $containerPeaks
    total_configured_container_limit_bytes = $limitsBytes
    sum_of_per_container_peak_bytes = $peaksSumBytes
    peak_simultaneous_container_bytes = $peakConcurrentBytes
    docker_vm_memory_bytes = $dockerMemoryBytes
    configured_limits_fit_docker_vm = $limitsBytes -le $dockerMemoryBytes
    observed_peak_fit_docker_vm = $peakConcurrentBytes -le $dockerMemoryBytes
}
$json = $result | ConvertTo-Json -Depth 8
Set-Content -LiteralPath $SummaryPath -Value $json -Encoding utf8
$json
