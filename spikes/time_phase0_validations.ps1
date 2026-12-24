$ErrorActionPreference = 'Stop'
$results = [System.Collections.Generic.List[object]]::new()
$repo = (Get-Location).Path
$dbt = Join-Path ([Environment]::GetFolderPath('ApplicationData')) 'Python\Python314\Scripts\dbt.exe'

function Measure-Validation([string]$Task, [string]$Name, [scriptblock]$Action, [bool]$ExpectedSuccess = $true) {
    $timer = [System.Diagnostics.Stopwatch]::StartNew()
    & $Action
    $exitCode = $LASTEXITCODE
    $timer.Stop()
    $success = ($exitCode -eq 0)
    $results.Add([pscustomobject]@{
        task = $Task
        validation = $Name
        elapsed_seconds = [math]::Round($timer.Elapsed.TotalSeconds, 3)
        exit_code = $exitCode
        expected_success = $ExpectedSuccess
        outcome_as_expected = ($success -eq $ExpectedSuccess)
    })
    if ($success -ne $ExpectedSuccess) { throw "Unexpected outcome for $Task $Name (exit=$exitCode)" }
}

Measure-Validation '0.3' 'Kafka and stream-topic produce/consume setup' { python spikes/check_kafka.py *> docs/kafka_smoke.log; Copy-Item docs/kafka_smoke.log docs/kafka_smoke.run.log -Force; $script:LASTEXITCODE }
Measure-Validation '0.3' 'SeaweedFS S3 object checks' { python spikes/check_object_store.py *> docs/object_store_run.log; if($LASTEXITCODE -eq 0){Copy-Item docs/object_store_run.log docs/object_store.json -Force}; $script:LASTEXITCODE }
Measure-Validation '0.3' 'Iceberg REST catalog to SeaweedFS batch write/read' { docker exec spikes-spark-1 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 /opt/spark/work-dir/iceberg_smoke.py rest *> docs/spark_rest.log; $script:LASTEXITCODE }
Measure-Validation '0.4' 'Spark local Iceberg batch write/read' { docker exec spikes-spark-1 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 /opt/spark/work-dir/iceberg_smoke.py local *> docs/spark_local.log; $script:LASTEXITCODE }
Measure-Validation '0.4' 'Kafka Structured Streaming to Iceberg' { docker exec spikes-spark-1 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 /opt/spark/work-dir/kafka_to_iceberg.py *> docs/spark_streaming.log; $script:LASTEXITCODE }

$env:DBT_PROFILES_DIR = Join-Path $repo 'spikes/dbt-spark'
Measure-Validation '0.5' 'dbt-spark Thrift model attempt' { & $dbt run --project-dir spikes/dbt-spark *> docs/dbt_spark_run.log; $script:LASTEXITCODE } $false
$env:DBT_PROFILES_DIR = Join-Path $repo 'spikes/dbt-duckdb'
Measure-Validation '0.5' 'dbt-duckdb model on TLC Parquet' { & $dbt run --project-dir spikes/dbt-duckdb *> docs/dbt_duckdb_run.log; $script:LASTEXITCODE }
Measure-Validation '0.5' 'dbt-duckdb not_null test' { & $dbt test --project-dir spikes/dbt-duckdb *> docs/dbt_duckdb_test.log; $script:LASTEXITCODE }
Measure-Validation '0.6' 'Dagster asset materialization' { python spikes/run_dagster_asset.py *> docs/dagster_materialize.log; $script:LASTEXITCODE }
Measure-Validation '0.6' 'Dagster asset graph query' { python spikes/check_dagster_graph.py *> docs/dagster_graphql_check.log; $script:LASTEXITCODE }

$summary = [pscustomobject]@{
    note = 'Per-validation elapsed time after image pulls, installs, and service setup; not full task wall time.'
    validations = $results
}
$summary | ConvertTo-Json -Depth 8 | Set-Content -Encoding utf8 docs/phase0_validation_times.json
Get-Content docs/phase0_validation_times.json
