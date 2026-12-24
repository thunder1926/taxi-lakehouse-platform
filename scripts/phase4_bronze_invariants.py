import json
from datetime import datetime, timezone
from pyhive import hive

conn = hive.Connection(host="localhost", port=10000, username="phase4-audit")
cur = conn.cursor()
table = "phase1.bronze.taxi_trips_raw"
cur.execute(f"select count(1), count(distinct event_id), count(distinct concat(cast(kafka_partition as string), ':', cast(kafka_offset as string))) from {table}")
rows, event_ids, coordinates = cur.fetchone()
cur.execute(f"select kafka_partition, min(kafka_offset), max(kafka_offset), count(distinct kafka_offset) from {table} group by kafka_partition order by kafka_partition")
partitions = []
for p, lo, hi, n in cur.fetchall():
    partitions.append({"partition": int(p), "min_offset": int(lo), "max_offset": int(hi), "distinct_offsets": int(n), "gap_free": int(hi)-int(lo)+1 == int(n)})
cur.execute("select count(1) from phase1.silver.silver_trips")
silver = cur.fetchone()[0]
cur.execute("select count(1) from phase1.silver.silver_trips_quarantine")
quarantine = cur.fetchone()[0]
out = {"status": "passed" if rows == coordinates and all(p["gap_free"] for p in partitions) and event_ids == silver + quarantine else "failed",
       "generated_at_utc": datetime.now(timezone.utc).isoformat(), "bronze_rows": rows,
       "distinct_kafka_coordinates": coordinates, "distinct_event_ids": event_ids,
       "silver_rows": silver, "quarantine_rows": quarantine,
       "event_id_reconciliation": event_ids == silver + quarantine, "partition_offsets": partitions,
       "all_partitions_gap_free": all(p["gap_free"] for p in partitions)}
with open("results/phase4_bronze_invariants.json", "w", encoding="utf-8") as f:
    json.dump(out, f, indent=2)
    f.write("\n")
print(json.dumps(out, separators=(",", ":")))
cur.close(); conn.close()
