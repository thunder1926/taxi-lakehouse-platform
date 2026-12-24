"""Verify Iceberg insert-only MERGE behavior on Kafka coordinates in a disposable table."""

import json
from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("phase3-iceberg-coordinate-merge-probe").getOrCreate()
table = "phase1.bronze.phase3_merge_probe"
result = {"status": "running", "table": table}
try:
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} (kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, payload STRING) USING iceberg")
    spark.sql(f"INSERT INTO {table} VALUES ('taxi.trips.raw', 0, 17, 'first')")
    spark.sql(f"""MERGE INTO {table} AS target
        USING (SELECT 'taxi.trips.raw' AS kafka_topic, 0 AS kafka_partition,
                      CAST(17 AS BIGINT) AS kafka_offset, 'replay' AS payload) AS source
        ON target.kafka_topic = source.kafka_topic
           AND target.kafka_partition = source.kafka_partition
           AND target.kafka_offset = source.kafka_offset
        WHEN NOT MATCHED THEN INSERT *""")
    rows = [row.asDict() for row in spark.table(table).collect()]
    result.update({"row_count_after_replay_merge": len(rows), "rows": rows,
                   "status": "passed" if len(rows) == 1 and rows[0]["payload"] == "first" else "failed"})
    if result["status"] != "passed":
        raise RuntimeError(f"expected one preserved first-seen row after coordinate replay, observed {rows!r}")
except Exception as exc:
    result.update({"status": "failed", "error": f"{type(exc).__name__}: {exc}"})
finally:
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        result["probe_table_dropped"] = True
    except Exception as exc:
        result["probe_table_dropped"] = False
        result["drop_error"] = f"{type(exc).__name__}: {exc}"
    Path("/workspace/results/phase3_coordinate_merge_probe.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    spark.stop()
