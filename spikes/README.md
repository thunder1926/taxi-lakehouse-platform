# Phase 0 feasibility spikes

`dbt-duckdb/` demonstrated a Parquet-based dbt fallback on the real TLC file; it did not prove direct Iceberg support. `dbt-spark/` checked the Spark Thrift connection, while its model run could not use the Iceberg catalog plugin in that SQL session. `spark/` exercised local and S3-backed Spark/Iceberg batch access and a small checkpointed Kafka stream. These are historical feasibility experiments, not production assets. Generated targets, logs, caches, local user config, Derby files, and runtime metadata were omitted. See `docs/PHASE0_REPORT.md`.
