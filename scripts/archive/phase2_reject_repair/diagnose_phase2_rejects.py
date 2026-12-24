"""Read the exact injected Kafka records without modifying consumer offsets."""

import json
from pathlib import Path

from kafka import KafkaConsumer, TopicPartition

injection = json.loads(Path("results/phase2_malformed_injection.json").read_text(encoding="utf-8"))
consumer = KafkaConsumer(bootstrap_servers="localhost:9092", group_id=None, enable_auto_commit=False,
                        auto_offset_reset="earliest", request_timeout_ms=5000, api_version_auto_timeout_ms=5000)
parts = list({TopicPartition(item["topic"], item["partition"]) for item in injection["messages"]})
consumer.assign(parts)
records = {}
for item in injection["messages"]:
    tp = TopicPartition(item["topic"], item["partition"])
    consumer.seek(tp, item["offset"])
    for _ in range(5):
        batches = consumer.poll(timeout_ms=300)
        match = next((message for messages in batches.values() for message in messages
                      if message.partition == item["partition"] and message.offset == item["offset"]), None)
        if match:
            records[(item["partition"], item["offset"])] = {
                "value": match.value.decode("utf-8", errors="replace"),
                "timestamp_ms": match.timestamp,
                "timestamp_type": match.timestamp_type,
            }
            break
consumer.close()
result = {"status": "diagnosed", "messages": []}
for item in injection["messages"]:
    observed = records.get((item["partition"], item["offset"]))
    result["messages"].append({**item, "observed_payload": observed.get("value") if observed else None,
                               "kafka_timestamp_ms": observed.get("timestamp_ms") if observed else None,
                               "kafka_timestamp_type": observed.get("timestamp_type") if observed else None})
Path("results/phase2_reject_diagnosis.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
print(json.dumps(result, indent=2))
