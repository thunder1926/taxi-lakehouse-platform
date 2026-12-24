"""Prepare an idempotent repair input for malformed Kafka coordinates missing from rejects."""

import json
from pathlib import Path

injected = json.loads(Path("results/phase2_malformed_injection.json").read_text(encoding="utf-8"))
diagnosis = json.loads(Path("results/phase2_reject_diagnosis.json").read_text(encoding="utf-8"))
table_diagnosis = json.loads(Path("results/phase2_reject_table_diagnosis.json").read_text(encoding="utf-8"))
missing = {(item["partition"], item["offset"]) for item in table_diagnosis["injected_messages_absent_from_rejects"]}
payloads = {(item["partition"], item["offset"]): item for item in diagnosis["messages"]}
messages = []
for item in injected["messages"]:
    key = (item["partition"], item["offset"])
    if key in missing:
        payload = payloads[key]
        messages.append({"topic": item["topic"], "partition": item["partition"], "offset": item["offset"],
                         "raw_payload": payload["observed_payload"], "kafka_timestamp_ms": payload["kafka_timestamp_ms"],
                         "label": item["label"]})
result = {"status": "prepared", "messages": messages}
Path("results/phase2_reject_backfill_input.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
print(json.dumps(result, indent=2))
