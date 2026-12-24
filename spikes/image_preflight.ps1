param([string]$OutputPath = "docs/image_manifest_preflight.json")
$ErrorActionPreference = 'Stop'
$images = @(
    'apache/kafka:4.1.0',
    'chrislusf/seaweedfs:4.48',
    'apache/iceberg-rest-fixture:1.9.2',
    'apache/spark:3.5.6'
)
$results = foreach ($image in $images) {
    $raw = docker manifest inspect $image 2>&1
    if ($LASTEXITCODE -ne 0) {
        $registryError = ($raw -join "`n")
        $localId = docker image inspect --format '{{.Id}}' $image 2>$null
        [pscustomobject]@{ image = $image; found = $false; local_available = ($LASTEXITCODE -eq 0); local_image_id = $localId; registry_error = $registryError }
        continue
    }
    $manifest = ($raw -join "`n") | ConvertFrom-Json
    [pscustomobject]@{
        image = $image
        found = $true
        platforms = @($manifest.manifests | Where-Object { $_.platform.os -eq 'linux' } | ForEach-Object { "$($_.platform.os)/$($_.platform.architecture)" })
        digests = @($manifest.manifests | ForEach-Object { $_.digest })
    }
}
$json = $results | ConvertTo-Json -Depth 8
Set-Content -LiteralPath $OutputPath -Value $json -Encoding utf8
$json
