$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$source = Join-Path $root "data/raw/taxi_zone_lookup.csv"
$destination = Join-Path $root "dbt/seeds/taxi_zone_lookup.csv"
Copy-Item -LiteralPath $source -Destination $destination -Force
$rows = @(Import-Csv -LiteralPath $destination)
if ($rows.Count -eq 0) { throw "Taxi zone seed copy contains zero rows" }
$result = [pscustomobject]@{
    status = "completed"
    captured_at_utc = [DateTime]::UtcNow.ToString("o")
    taxi_zone_seed_source = "data/raw/taxi_zone_lookup.csv"
    taxi_zone_seed_path = "dbt/seeds/taxi_zone_lookup.csv"
    taxi_zone_data_rows = $rows.Count
    taxi_zone_columns = @($rows[0].PSObject.Properties.Name)
    official_dictionary_url = "https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf"
    payment_type_codes = @(0,1,2,3,4,5,6)
    rate_code_values = @(1,2,3,4,5,6,99)
}
$result | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $root "results/phase3_sources.json") -Encoding utf8
Get-Content -LiteralPath (Join-Path $root "results/phase3_sources.json")
