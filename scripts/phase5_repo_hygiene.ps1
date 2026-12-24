$ErrorActionPreference = 'Stop'
$root = (Get-Location).Path
$tracked = @(git ls-files)
$items = foreach ($path in $tracked) {
    $full = Join-Path $root $path
    if (-not (Test-Path -LiteralPath $full -PathType Leaf)) { continue }
    $file = Get-Item -LiteralPath $full
    $runtime = $path -match '(^|/)(metastore_db|spark-warehouse|__pycache__|\.pytest_cache|logs|target)(/|$)|(^|/)derby\.log$'
    $oversized = $file.Length -gt 5MB
    if ($runtime -or $oversized) {
        [pscustomobject]@{path=$path;size_bytes=[long]$file.Length;runtime_artifact=[bool]$runtime;over_5mb=[bool]$oversized}
    }
}
$result = [ordered]@{status='passed';audited_tracked_file_count=$tracked.Count;runtime_or_oversized_file_count=@($items).Count;runtime_artifact_count=@($items | Where-Object runtime_artifact).Count;over_5mb_count=@($items | Where-Object over_5mb).Count;files=@($items)}
$result | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath 'results/phase5_repo_hygiene.json' -Encoding utf8
[pscustomobject]@{status=$result.status;tracked=$tracked.Count;runtime_or_oversized=$result.runtime_or_oversized_file_count;runtime_artifacts=$result.runtime_artifact_count;over_5mb=$result.over_5mb_count;result='results/phase5_repo_hygiene.json'} | ConvertTo-Json -Compress
