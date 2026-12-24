"""Read current rejects records and injected coordinates for diagnosis."""

import json
from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("inspect-phase2-rejects").getOrCreate()
injection = json.loads(Path("/workspace/results/phase2_malformed_injection.json").read_text(encoding="utf-8"))
rows = [row.asDict(recursive=True) for row in spark.table("phase1.bronze.taxi_trips_rejects")
        .select("raw_payload", "kafka_partition", "kafka_offset", "reject_reason")
        .orderBy("kafka_partition", "kafka_offset").collect()]
coords = {(item["partition"], item["offset"]): item["label"] for item in injection["messages"]}
result = {"status": "diagnosed", "injected_messages": injection["messages"],
          "reject_rows": rows, "injected_messages_absent_from_rejects": [
              {"label": label, "partition": partition, "offset": offset}
              for (partition, offset), label in coords.items()
              if not any(row["kafka_partition"] == partition and row["kafka_offset"] == offset for row in rows)
          ]}
Path("/workspace/results/phase2_reject_table_diagnosis.json").write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
print(json.dumps(result, indent=2, default=str))
spark.stop()
