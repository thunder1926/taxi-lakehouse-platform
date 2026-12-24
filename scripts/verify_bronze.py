"""Verify Bronze table invariants against the real NYC TLC Parquet source."""

import argparse
import json
import random
import sys
from datetime import datetime
from pathlib import Path
sys.path.insert(0, "/workspace/src")
from producer.events import row_to_event

from pyspark.sql import SparkSession, functions as F

from contract.event_schema import EVENT_FIELD_NAMES

TABLE = "phase1.bronze.taxi_trips_raw"
REJECTS = "phase1.bronze.taxi_trips_rejects"
SOURCE = "/workspace/data/raw/yellow_tripdata_2024-01.parquet"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["first_replay", "second_replay", "rejects", "rejects_retry", "rejects_final", "rejects_corrected", "restart_graceful", "restart_kill", "checkpoint_compose_restart", "clean_rerun"])
    parser.add_argument("--expected-rows", type=int, required=True)
    parser.add_argument("--expected-distinct-event-ids", type=int, required=True)
    parser.add_argument("--expected-rejects", type=int, default=0)
    parser.add_argument("--source-start-row", type=int, default=0)
    parser.add_argument("--source-rows", type=int, default=100000)
    parser.add_argument("--sample-size", type=int, default=200)
    parser.add_argument("--injection-file", default="/workspace/results/phase2_malformed_injection.json")
    parser.add_argument("--result-file", default="/workspace/results/phase2_bronze_verification.json")
    parser.add_argument("--standalone-result", action="store_true", help="write this run only, without merging prior stages")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("verify-bronze").getOrCreate()
    bronze = spark.table(TABLE)
    rejects = spark.table(REJECTS)
    row_count = bronze.count()
    distinct_coordinates = bronze.select("kafka_partition", "kafka_offset").distinct().count()
    distinct_event_ids = bronze.select("event_id").distinct().count()
    # Kafka coordinates must be continuous across both sinks. Rejected messages
    # are intentionally absent from Bronze, so checking Bronze alone reports
    # valid gaps whenever malformed offsets are interleaved with a replay.
    bronze_coordinates = bronze.select("kafka_partition", "kafka_offset")
    reject_coordinates = rejects.select("kafka_partition", "kafka_offset")
    all_coordinates = bronze_coordinates.unionByName(reject_coordinates)
    all_coordinate_count = all_coordinates.count()
    distinct_all_coordinates = all_coordinates.distinct().count()
    per_partition = [r.asDict() for r in all_coordinates.groupBy("kafka_partition").agg(
        F.countDistinct("kafka_offset").alias("offset_count"),
        F.min("kafka_offset").alias("min_offset"), F.max("kafka_offset").alias("max_offset")
    ).collect()]
    all_coordinates_unique = distinct_all_coordinates == all_coordinate_count
    no_offset_gaps = all_coordinates_unique and all(
        r["min_offset"] == 0 and r["max_offset"] - r["min_offset"] + 1 == r["offset_count"]
        for r in per_partition
    )
    reject_count = rejects.count()
    injection_check = {"status": "not_applicable"}
    rejected_not_bronze = {"status": "not_applicable"}
    sensible_reasons = {"status": "not_applicable"}
    if args.expected_rejects:
        injection = json.loads(Path(args.injection_file).read_text())
        coordinates = [(m["partition"], m["offset"], m["label"]) for m in injection["messages"]]
        reject_rows = rejects.select("kafka_partition", "kafka_offset", "reject_reason").collect()
        reject_map = {(r["kafka_partition"], r["kafka_offset"]): r["reject_reason"] for r in reject_rows}
        injected_coords = [(p, o) for p, o, _ in coordinates]
        injection_check = {"status": "passed" if all(coord in reject_map for coord in injected_coords) else "failed",
                           "injected_count": len(injected_coords), "found_in_rejects": sum(coord in reject_map for coord in injected_coords)}
        injected_condition = None
        for partition, offset, _ in coordinates:
            term = (F.col("kafka_partition") == partition) & (F.col("kafka_offset") == offset)
            injected_condition = term if injected_condition is None else injected_condition | term
        present_bronze = bronze.where(injected_condition).count()
        rejected_not_bronze = {"status": "passed" if present_bronze == 0 else "failed", "injected_coordinates_in_bronze": present_bronze}
        expected_reasons = {"invalid_json": "invalid_json_or_contract", "missing_required_field": "missing_event_id",
                            "wrong_type": "invalid_json_or_contract", "empty_value": "empty_value"}
        mismatched_reasons = [{"label": label, "observed": reject_map.get((partition, offset)), "expected": expected_reasons[label]}
                              for partition, offset, label in coordinates
                              if reject_map.get((partition, offset)) != expected_reasons[label]]
        sensible_reasons = {"status": "passed" if not mismatched_reasons else "failed", "expected_reason_by_input": expected_reasons,
                            "mismatches": mismatched_reasons}

    rng = random.Random(20261023)
    sample_indexes = sorted(rng.sample(range(args.source_rows), min(args.sample_size, args.source_rows)))
    sample_index_set = set(sample_indexes)
    expected = {}
    source_rows = spark.read.parquet(SOURCE).rdd.zipWithIndex().filter(
        lambda pair: args.source_start_row <= pair[1] < args.source_start_row + args.source_rows
        and pair[1] - args.source_start_row in sample_index_set
    ).collect()
    for row, row_index in source_rows:
        source = row.asDict(recursive=True)
        event = row_to_event(source, SOURCE, row_index)
        expected[event["event_id"]] = event
    sample_ids = list(expected)
    actual_rows = bronze.where(F.col("event_id").isin(sample_ids)).collect()
    actual = {row["event_id"]: row.asDict(recursive=True) for row in actual_rows}
    sample_matches = len(actual) == len(sample_ids) == len(expected)
    mismatches = []
    for identifier in sample_ids:
        source = expected[identifier]
        target = actual.get(identifier)
        if target is None:
            mismatches.append(identifier)
            continue
        for field in EVENT_FIELD_NAMES:
            expected_value = source[field]
            observed = target[field]
            if field == "event_time" and expected_value is not None:
                expected_value = datetime.fromisoformat(expected_value)
            if observed != expected_value:
                mismatches.append(f"{identifier}:{field}")
                break
    sample_matches = sample_matches and not mismatches
    checks = {
        "bronze_row_count": {"status": "passed" if row_count == args.expected_rows else "failed", "observed": row_count, "expected": args.expected_rows},
        "distinct_kafka_coordinates": {"status": "passed" if distinct_coordinates == row_count else "failed", "observed": distinct_coordinates, "bronze_rows": row_count},
        "no_offset_gaps_per_partition": {"status": "passed" if no_offset_gaps else "failed",
                                         "coordinate_rows_across_bronze_and_rejects": all_coordinate_count,
                                         "distinct_coordinates_across_bronze_and_rejects": distinct_all_coordinates,
                                         "all_coordinates_unique": all_coordinates_unique,
                                         "partitions": per_partition},
        "distinct_event_ids": {"status": "passed" if distinct_event_ids == args.expected_distinct_event_ids else "failed", "observed": distinct_event_ids, "expected": args.expected_distinct_event_ids},
        "source_sample_row_for_row": {"status": "passed" if sample_matches else "failed", "sample_size": len(sample_ids), "seed": 20261023, "mismatch_count": len(mismatches), "first_mismatches": mismatches[:10]},
        "reject_count": {"status": "passed" if reject_count == args.expected_rejects else "failed", "observed": reject_count, "expected": args.expected_rejects},
        "injected_messages_in_rejects": injection_check,
        "injected_messages_absent_from_bronze": rejected_not_bronze,
        "reject_reasons_sensible": sensible_reasons,
    }
    result = {"stage": args.stage, "status": "passed" if all(v["status"] in {"passed", "not_applicable"} for v in checks.values()) else "failed", "checks": checks}
    path = Path(args.result_file)
    if args.standalone_result:
        output = {"status": result["status"], "run": result}
    else:
        prior = json.loads(path.read_text()) if path.exists() else {"stages": {}}
        prior.setdefault("stages", {})[args.stage] = result
        prior["status"] = "passed" if all(x["status"] == "passed" for x in prior["stages"].values()) else "failed"
        output = prior
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(output, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    spark.stop()
    return 0 if result["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
