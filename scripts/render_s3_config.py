"""Write SeaweedFS IAM configuration to its named volume from .env values."""

import json
import os
from pathlib import Path


access_key = os.environ["S3_ACCESS_KEY"]
secret_key = os.environ["S3_SECRET_KEY"]
if not access_key or not secret_key or "replace-with" in secret_key:
    raise SystemExit("Set S3_ACCESS_KEY and S3_SECRET_KEY in .env before starting the stack")

config = {
    "identities": [{
        "name": "phase1-local",
        "credentials": [{"accessKey": access_key, "secretKey": secret_key}],
        "actions": ["Admin", "Read", "List", "Tagging", "Write"],
    }]
}
target = Path("/run/seaweed/s3.json")
target.parent.mkdir(parents=True, exist_ok=True)
target.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
# SeaweedFS runs as a non-root user in the pinned image. The config volume is
# mounted read-only, so allow that runtime user to read the credential file.
target.chmod(0o644)
print("SeaweedFS S3 identity config written to the named volume")
