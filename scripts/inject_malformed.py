"""Publish a labelled four-message malformed-input test set to Kafka."""

import json
import argparse
import time
from pathlib import Path

from kafka import KafkaProducer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--result-file", default="results/phase2_malformed_injection.json")
    args = parser.parse_args()
    payloads = [
        ("invalid_json", b"{not-json"),
        ("missing_required_field", json.dumps({"schema_version": 1}).encode()),
        ("wrong_type", json.dumps({"event_id": "wrong-type", "event_time": "2024-01-01T00:00:00", "schema_version": "one"}).encode()),
        ("empty_value", b""),
    ]
    producer = KafkaProducer(bootstrap_servers="localhost:9092", acks="all")
    sent = []
    try:
        for label, value in payloads:
            metadata = producer.send("taxi.trips.raw", key=f"phase2-test-{label}".encode(), value=value).get(timeout=30)
            sent.append({"label": label, "topic": metadata.topic, "partition": metadata.partition, "offset": metadata.offset})
        producer.flush()
    finally:
        producer.close()
    result = {"status": "sent", "test_inputs": "hand-made malformed messages", "sent_at_unix": time.time(), "messages": sent}
    path = Path(args.result_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
