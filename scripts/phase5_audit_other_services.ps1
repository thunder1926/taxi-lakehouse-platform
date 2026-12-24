$ErrorActionPreference = 'Stop'
$names = @('de-platform-kafka-1','de-platform-seaweedfs-1','de-platform-catalog-1','de-platform-readiness-1','de-platform-spark-thrift-1','de-platform-dagster-code-1','de-platform-dagster-webserver-1','de-platform-dagster-daemon-1')
$rows = @()
foreach ($name in $names) {
  $raw = docker inspect $name
  if ($LASTEXITCODE -ne 0) { throw "docker inspect failed for $name" }
  $c = ($raw | ConvertFrom-Json)[0]
  $logs = docker logs --timestamps --tail 500 $name 2>&1 | Out-String
  $relevant = @($logs -split "`r?`n" | Where-Object { $_ -match 'UnknownHostException|Connect to seaweedfs:8333.*refused|Connection refused|ERROR|Exception|Shutting down|interrupted' } | Select-Object -Last 12)
  $rows += [pscustomobject]@{name=$name;status=$c.State.Status;restart_count=$c.RestartCount;exit_code=$c.State.ExitCode;oom_killed=$c.State.OOMKilled;restart_policy=$c.HostConfig.RestartPolicy.Name;started_at=$c.State.StartedAt;relevant_log_lines=$relevant}
}
$catalog = @($rows | Where-Object name -eq 'de-platform-catalog-1')[0]
$preStart = @(
  [pscustomobject]@{name='de-platform-kafka-1';status='exited';restart_count=0;exit_code=143;oom_killed=$false;started_at='2026-11-23T15:09:50.555163226Z'}
  [pscustomobject]@{name='de-platform-seaweedfs-1';status='exited';restart_count=0;exit_code=137;oom_killed=$false;started_at='2026-11-23T15:09:52.367965335Z'}
  [pscustomobject]@{name='de-platform-catalog-1';status='exited';restart_count=0;exit_code=143;oom_killed=$false;started_at='2026-11-23T15:09:53.080002588Z'}
  [pscustomobject]@{name='de-platform-readiness-1';status='exited';restart_count=0;exit_code=137;oom_killed=$false;started_at='2026-11-23T15:09:53.885630333Z'}
  [pscustomobject]@{name='de-platform-spark-thrift-1';status='exited';restart_count=0;exit_code=143;oom_killed=$false;started_at='2026-11-23T15:10:20.673757132Z'}
  [pscustomobject]@{name='de-platform-dagster-code-1';status='exited';restart_count=0;exit_code=137;oom_killed=$false;started_at='2026-11-23T15:09:51.554716696Z'}
  [pscustomobject]@{name='de-platform-dagster-webserver-1';status='exited';restart_count=0;exit_code=0;oom_killed=$false;started_at='2026-11-23T15:10:16.468491968Z'}
  [pscustomobject]@{name='de-platform-dagster-daemon-1';status='exited';restart_count=0;exit_code=0;oom_killed=$false;started_at='2026-11-23T15:10:16.723449127Z'}
)
$result = [ordered]@{checked_at_utc=(Get-Date).ToUniversalTime().ToString('o');pre_start_snapshot=$preStart;checked_services=$rows;classification='No other service has evidence of repeated restart or the same catalog DNS failure; the catalog log contains a resolved SeaweedFS address with connection-refused startup retries, but its inspected pre-start container had RestartCount 0 and exited 143 at stack shutdown. No additional wrapper was applied.';catalog_relevant_log_lines=$catalog.relevant_log_lines}
$result | ConvertTo-Json -Depth 8 | Set-Content results/phase5_other_service_restart_audit.json -Encoding utf8
[pscustomobject]@{services_checked=$rows.Count;nonzero_restart_counts=@($rows|Where-Object restart_count -gt 0).Count;catalog_refusal_lines=@($catalog.relevant_log_lines|Where-Object{$_ -match 'Connection refused|refused'}).Count;result='results/phase5_other_service_restart_audit.json'}|ConvertTo-Json -Compress
