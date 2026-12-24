# Data sources

The data used by this project comes from the New York City Taxi and Limousine Commission (TLC) [Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). TLC notes that the trip records are supplied by technology providers and does not represent that they are accurate. Review the City's [Terms of Use](https://www.nyc.gov/main/terms-of-use) and TLC source page before use.

Data is downloaded locally into the gitignored `data/raw/` directory. Data files are not redistributed in this repository. Retrieval dates for the two pre-existing local files were not recorded; hashes and row count were verified on 2026-12-14.

| File | Official source URL | Local rows | SHA-256 | Retrieval date |
|---|---|---:|---|---|
| `yellow_tripdata_2024-01.parquet` | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet` | 2,964,624 | `C4D59DA7BBC8ABAEEEB1727947EE93D9891A71ACB42854BD80DB1571B2030510` | Not recorded; hash verified 2026-12-14 |
| `taxi_zone_lookup.csv` | `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv` | — | `1A99E105092230F8620F301EDCCA7F80D3080642FF404D28ED957D3FA222C8ED` | Not recorded; hash verified 2026-12-14 |

Run `python scripts/download_data.py --check` to verify the local files. Running `python scripts/download_data.py` fetches missing or hash-mismatched files to temporary `.part` files, checks the recorded hash, and only then replaces the final path. Downloads have a 10-minute total time limit and report progress.
