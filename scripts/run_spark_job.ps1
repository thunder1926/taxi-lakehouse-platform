param(
    [Parameter(Mandatory = $true, Position = 0)][string]$Job,
    [Parameter(Position = 1, ValueFromRemainingArguments = $true)][string[]]$JobArguments
)
$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false
$sparkArgs = @(
    "--profile", "validation", "run", "--rm", "--entrypoint", "/opt/spark/bin/spark-submit", "spark",
    "--conf", "spark.sql.catalog.phase1=org.apache.iceberg.spark.SparkCatalog",
    "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "--conf", "spark.sql.catalog.phase1.type=rest",
    "--conf", "spark.sql.catalog.phase1.uri=http://catalog:8181",
    "--conf", "spark.sql.catalog.phase1.warehouse=s3://warehouse/",
    "--conf", "spark.sql.catalog.phase1.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    "--conf", "spark.sql.catalog.phase1.s3.endpoint=http://seaweedfs:8333",
    "--conf", "spark.sql.catalog.phase1.s3.path-style-access=true",
    "--conf", "spark.sql.catalog.phase1.s3.region=us-east-1",
    "--conf", "spark.sql.defaultCatalog=phase1",
    "/workspace/$Job"
)
if ($JobArguments) { $sparkArgs += $JobArguments }
docker compose @sparkArgs
exit $LASTEXITCODE
