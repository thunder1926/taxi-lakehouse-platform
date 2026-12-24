param(
    [string]$OutputPath = "docs/phase1_image_preflight.json"
)

$images = @(
    "apache/kafka:4.1.0",
    "chrislusf/seaweedfs:4.48",
    "apache/iceberg-rest-fixture:1.9.2",
    "python:3.12.8-slim",
    "apache/spark:3.5.6"
)
$results = @()
foreach ($image in $images) {
    $stdout = (& docker manifest inspect $image 2>&1 | Out-String)
    $exitCode = $LASTEXITCODE
    $stderr = ""
    $status = if ($exitCode -eq 0) { "found" } else { "missing_or_error" }
    $platforms = @()
    if ($status -eq "found") {
        try {
            $manifest = $stdout | ConvertFrom-Json
            if ($manifest.manifests) {
                $platforms = @($manifest.manifests | ForEach-Object { "$($_.platform.os)/$($_.platform.architecture)" } | Sort-Object -Unique)
            }
            elseif ($manifest.architecture) {
                $platforms = @("$($manifest.os)/$($manifest.architecture)")
            }
        }
        catch { $status = "found_manifest_parse_error" }
    }
    $results += [pscustomobject]@{
        image = $image
        status = $status
        exit_code = $exitCode
        platforms = $platforms
        stdout = $stdout.Trim()
        stderr = $stderr.Trim()
    }
}
$parent = Split-Path -Parent $OutputPath
if ($parent) { New-Item -ItemType Directory -Path $parent -Force | Out-Null }
$results | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath $OutputPath -Encoding utf8
$results | Select-Object image,status,platforms,stderr | Format-Table -AutoSize
if ($results.status -contains "missing_or_error" -or $results.status -contains "found_manifest_parse_error") { exit 1 }
