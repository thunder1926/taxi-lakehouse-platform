$ErrorActionPreference = 'Stop'
$project = if ($env:COMPOSE_PROJECT_NAME) { $env:COMPOSE_PROJECT_NAME } else { 'taxi-lakehouse-platform' }
$topic = 'taxi.trips.scratch'
$kafka = "${project}-kafka-1"
$dagster = "${project}-dagster-code-1"
$started = (Get-Date).ToUniversalTime().ToString('o')
$reset = $false
$result = [ordered]@{status='running'; topic=$topic; started_at_utc=$started; topic_partitions=3}
try {
    $names = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
    if ($names -contains $topic) {
        $null = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $topic
        if ($LASTEXITCODE -ne 0) { throw 'Could not delete prior scratch topic.' }
        $reset = $true
        $deadline = (Get-Date).AddSeconds(45)
        do {
            Start-Sleep -Seconds 2
            $names = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
        } while (($names -contains $topic) -and (Get-Date) -lt $deadline)
        if ($names -contains $topic) { throw 'Scratch topic did not disappear after delete.' }
    }
    $null = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $topic --partitions 3 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw 'Could not create scratch topic.' }
    $before = @(docker exec $kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $topic)
    if (($before | Where-Object { $_ -notmatch ':0$' }).Count -gt 0 -or $before.Count -ne 3) { throw "Scratch offsets did not start at zero: $before" }
    $stdout = docker exec $dagster python -m producer --file /data/raw/yellow_tripdata_2024-01.parquet --rate 4000 --outliers --bootstrap-servers kafka:29092 --topic $topic --result-dir /tmp/results 2> logs/phase4_producer_scratch.stderr.log
    $exitCode = $LASTEXITCODE
    $stdout | Set-Content logs/phase4_producer_scratch.stdout.log -Encoding utf8
    $producer = ($stdout -join "`n") | ConvertFrom-Json
    if ($exitCode -ne 0 -or $producer.status -ne 'sent' -or $producer.rows_sent -ne 18) {
        throw "Producer proof failed: exit=$exitCode status=$($producer.status) rows=$($producer.rows_sent)"
    }
    $saved = docker exec $dagster cat $producer.result_file
    if ($LASTEXITCODE -ne 0) { throw 'Producer result JSON could not be read from the Dagster container.' }
    $saved | Set-Content results/phase4_producer_scratch_topic_result.json -Encoding utf8
    $savedObject = ($saved -join "`n") | ConvertFrom-Json
    $after = @(docker exec $kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $topic)
    $offsets = @($after | ForEach-Object { [long](($_ -split ':')[-1]) })
    if (($offsets | Measure-Object -Sum).Sum -ne 18) { throw "Expected 18 scratch topic records; end offsets were $after" }
    $result = [ordered]@{status='passed';topic=$topic;started_at_utc=$started;finished_at_utc=(Get-Date).ToUniversalTime().ToString('o');topic_partitions=3;prior_scratch_topic_deleted=$reset;initial_end_offsets=$before;producer_exit_code=$exitCode;producer_status=$producer.status;rows_sent=$producer.rows_sent;producer_elapsed_seconds=$producer.elapsed_seconds;producer_rate_events_per_second=$producer.achieved_rate_rows_per_second;producer_result_path=$producer.result_file;result_file_written=($savedObject.status -eq 'sent' -and $savedObject.rows_sent -eq 18);final_end_offsets=$after;sum_end_offsets=($offsets|Measure-Object -Sum).Sum;raw_topic_published=$false;result_json='results/phase4_producer_scratch_topic_result.json';stdout_log='logs/phase4_producer_scratch.stdout.log';stderr_log='logs/phase4_producer_scratch.stderr.log'}
} catch {
    $result = [ordered]@{status='failed';topic=$topic;started_at_utc=$started;error="$($_.Exception.GetType().Name): $($_.Exception.Message)";prior_scratch_topic_deleted=$reset;raw_topic_published=$false}
} finally {
    $names = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null
    if ($names -contains $topic) {
        $null = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $topic
        $deadline = (Get-Date).AddSeconds(45)
        do {
            Start-Sleep -Seconds 2
            $names = docker exec $kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null
        } while (($names -contains $topic) -and (Get-Date) -lt $deadline)
        $result['scratch_topic_deleted'] = -not ($names -contains $topic)
    } else {
        $result['scratch_topic_deleted'] = $true
    }
    $result | ConvertTo-Json -Depth 8 | Set-Content results/phase4_producer_scratch_topic.json -Encoding utf8
}
if ($result.status -ne 'passed') { exit 1 }
