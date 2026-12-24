import json
from pathlib import Path
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("phase3-list-dbt-tables").getOrCreate()
dbs = [r[0] for r in spark.sql("show databases").collect()]
result = {"databases": dbs, "tables": {}}
for db in dbs:
    try:
        result["tables"][db] = [r[1] for r in spark.sql(f"show tables in `{db}`").collect()]
    except Exception as exc:
        result["tables"][db] = str(exc)
Path("/workspace/results/phase3_table_inventory.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
spark.stop()
