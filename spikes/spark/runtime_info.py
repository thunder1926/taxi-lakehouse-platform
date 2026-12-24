"""Record the Spark, Scala, JVM, Python, PySpark, and Py4J versions in this container."""
import importlib.metadata
import json
from pathlib import Path
import subprocess
import sys
import pyspark
import py4j

version = subprocess.run(
    ["/opt/spark/bin/spark-submit", "--version"],
    check=True,
    capture_output=True,
    text=True,
).stderr
result = {
    "spark_submit_version_output": version,
    "python": sys.version,
    "pyspark": pyspark.__version__,
    "py4j": py4j.__version__,
}
Path("/opt/spark/work-dir/runtime_info.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
print(json.dumps(result, indent=2))
