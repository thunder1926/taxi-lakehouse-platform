"""Combine initial and corrected malformed-injection coordinates for the final invariant run."""

import json
from pathlib import Path

attempts = ["results/phase2_malformed_injection.json", "results/phase2_malformed_injection_retry.json"]
messages = []
for file in attempts:
    messages.extend(json.loads(Path(file).read_text(encoding="utf-8"))["messages"])
coordinates = [(item["partition"], item["offset"]) for item in messages]
if len(coordinates) != len(set(coordinates)):
    raise RuntimeError("malformed injection attempts contain duplicate Kafka coordinates")
result = {"status": "combined", "test_inputs": "hand-made malformed messages", "attempt_files": attempts,
          "messages": messages}
Path("results/phase2_malformed_injections_all.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
print(json.dumps(result, indent=2))
