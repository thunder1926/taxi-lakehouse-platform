"""Summarize authored Phase 1 pins and settings into machine-readable evidence."""

import ast
import json
import re
from pathlib import Path

import yaml


compose = yaml.safe_load(Path("compose.yaml").read_text(encoding="utf-8"))
services = compose["services"]
init_ast = ast.parse(Path("scripts/init_stack.py").read_text(encoding="utf-8"))
init_constants = {}
for node in init_ast.body:
    if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
        if node.targets[0].id in {"PARTITIONS", "REPLICATION_FACTOR", "TOPIC", "BUCKET"}:
            init_constants[node.targets[0].id] = ast.literal_eval(node.value)

requirements = {}
for line in Path("requirements.txt").read_text(encoding="utf-8").splitlines():
    match = re.match(r"([^=<>!\s]+)==([^\s]+)$", line.strip())
    if match:
        requirements[match.group(1)] = match.group(2)

smoke_text = Path("scripts/phase1_smoke.py").read_text(encoding="utf-8")
row_count_match = re.search(r"^ROW_COUNT\s*=\s*([0-9_]+)", smoke_text, re.M)
profile = yaml.safe_load(Path("config/dbt/profiles.yml").read_text(encoding="utf-8"))
spark_dockerfile = Path("infra/Dockerfile.spark").read_text(encoding="utf-8")
tools_dockerfile = Path("infra/Dockerfile.tools").read_text(encoding="utf-8")
thrift_script = Path("scripts/run_thriftserver.sh").read_text(encoding="utf-8")
output = {
    "compose_images": {name: service.get("image") for name, service in services.items() if service.get("image")},
    "base_images": {"spark": re.search(r"^FROM\s+(\S+)", spark_dockerfile, re.M).group(1),
                    "tools": re.search(r"^FROM\s+(\S+)", tools_dockerfile, re.M).group(1)},
    "compose_memory_limits": {name: service["mem_limit"] for name, service in services.items() if service.get("mem_limit")},
    "named_volumes": sorted(compose.get("volumes", {}).keys()),
    "catalog_persistence_attempt": {
        "catalog_impl": services["catalog"]["environment"]["CATALOG_CATALOG__IMPL"],
        "uri": services["catalog"]["environment"]["CATALOG_URI"],
        "volume": services["catalog"]["volumes"][0],
    },
    "iceberg_packages": re.search(r"ICEBERG_PACKAGES=\"([^\"]+)\"", thrift_script).group(1).split(","),
    "init_topic_and_bucket": init_constants,
    "requirements_pins": requirements,
    "smoke_rows_per_pass": int(row_count_match.group(1).replace("_", "")) if row_count_match else None,
    "dbt_profile": {"connect_retries": profile["phase1"]["outputs"]["dev"]["connect_retries"],
                    "connect_timeout": profile["phase1"]["outputs"]["dev"]["connect_timeout"]},
}
Path("results").mkdir(exist_ok=True)
Path("results/phase1_config.json").write_text(json.dumps(output, indent=2, sort_keys=True) + "\n", encoding="utf-8")
print(json.dumps(output, indent=2, sort_keys=True))
