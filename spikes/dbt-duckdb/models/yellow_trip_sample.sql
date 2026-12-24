select VendorID, tpep_pickup_datetime, PULocationID
from read_parquet('D:/de-platform/data/raw/yellow_tripdata_2024-01.parquet')
limit 1000
