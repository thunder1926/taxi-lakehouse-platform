"""Dagster pipeline definitions for NYC TLC Taxi Platform (Phase 4).

Features:
- StaticPartitionsDefinition: 31 January 2024 dates + 'outliers'
- Source assets for raw Parquet and zone lookup
- Partitioned bronze_replay asset that publishes to Kafka and waits for stream catch-up
- Stream lag observation check
- dagster-dbt assets partitioned with window vars and dbt test checks
- Unpartitioned marts depending on all fact partitions
- Per-partition reconciliation check (bronze distinct == silver + quarantine == expected)
- Retry policies and metadata
- Jobs for partition pipeline and marts
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    Definitions,
    Field,
    MetadataValue,
    Output,
    PartitionsDefinition,
    RetryPolicy,
    SourceAsset,
    StaticPartitionsDefinition,
    asset,
    asset_check,
    define_asset_job,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets
from pyhive import hive

from producer.replay import replay
from src.quality_gate import evaluate_partition_gate

ROOT = Path("/workspace")
DBT_PROJECT_DIR = Path("/dbt")
MANIFEST_PATH = DBT_PROJECT_DIR / "target/manifest.json"


def _ensure_dbt_manifest() -> None:
    """Generate /dbt/target/manifest.json on fresh clones where target/ is absent."""
    if MANIFEST_PATH.is_file():
        return
    env = os.environ.copy()
    env.setdefault("DBT_HOST", "spark-thrift")
    env.setdefault("DBT_USER", "spark")
    env.setdefault("DBT_LOG_PATH", "/tmp/dbt-logs")
    subprocess.run(
        [
            "dbt", "parse",
            "--project-dir", str(DBT_PROJECT_DIR),
            "--profiles-dir", str(DBT_PROJECT_DIR),
            "--target-path", str(DBT_PROJECT_DIR / "target"),
        ],
        env=env,
        check=True,
    )


_ensure_dbt_manifest()

# 1. Partition Scheme (31 January 2024 dates + 'outliers')
PARTITIONS = [f"2024-01-{day:02d}" for day in range(1, 32)] + ["outliers"]
taxi_partitions_def = StaticPartitionsDefinition(PARTITIONS)
REPLAY_RATE_EVENTS_PER_SECOND = float(os.getenv("DAGSTER_REPLAY_RATE_EVENTS_PER_SECOND", "4000"))

# Load expected partition counts from results/phase4_partition_counts.json
COUNTS_PATH = ROOT / "results/phase4_partition_counts.json"
if COUNTS_PATH.exists():
    _counts_data = json.loads(COUNTS_PATH.read_text(encoding="utf-8"))
    EXPECTED_PARTITION_COUNTS = _counts_data.get("partition_counts", {})
else:
    EXPECTED_PARTITION_COUNTS = {f"2024-01-{day:02d}": 0 for day in range(1, 32)}
    EXPECTED_PARTITION_COUNTS["outliers"] = 18

# 2. Source Assets
yellow_tripdata_source = SourceAsset(
    key=AssetKey("yellow_tripdata_source"),
    description="Raw NYC TLC yellow trip Parquet file for January 2024",
)

taxi_zone_lookup_source = SourceAsset(
    key=AssetKey("taxi_zone_lookup_source"),
    description="TLC Taxi Zone lookup CSV file",
)


# Helper: get committed offsets from checkpoints directory or Thrift
def get_stream_committed_offsets() -> dict[int, int]:
    committed = {}
    checkpoints_dir = Path("/checkpoints/bronze")
    commits_dir = checkpoints_dir / "commits"
    offsets_dir = checkpoints_dir / "offsets"
    if commits_dir.exists() and offsets_dir.exists():
        commit_files = [int(f.name) for f in commits_dir.iterdir() if f.name.isdigit()]
        if commit_files:
            latest_batch = max(commit_files)
            offset_file = offsets_dir / str(latest_batch)
            if offset_file.exists():
                try:
                    for line in offset_file.read_text(encoding="utf-8").splitlines():
                        if "taxi.trips.raw" in line:
                            data = json.loads(line)
                            raw_offsets = data.get("taxi.trips.raw", {})
                            for p_str, off in raw_offsets.items():
                                committed[int(p_str)] = int(off)
                except Exception:
                    pass
    if not committed:
        # Fallback query to Thrift
        try:
            conn = hive.Connection(host="spark-thrift", port=10000, username="spark")
            cur = conn.cursor()
            cur.execute("select kafka_partition, max(kafka_offset) from phase1.bronze.taxi_trips_raw group by kafka_partition")
            for row in cur.fetchall():
                committed[int(row[0])] = int(row[1]) + 1
            conn.close()
        except Exception:
            pass
    return committed


# 3. Partitioned bronze_replay asset
@asset(
    key=AssetKey(["bronze", "taxi_trips_raw"]),
    partitions_def=taxi_partitions_def,
    deps=[yellow_tripdata_source],
    retry_policy=RetryPolicy(max_retries=2, delay=5),
    description="Replays a partition's TLC taxi trips to Kafka and waits for bronze streaming ingestion catch-up.",
)
def bronze_replay(context) -> Output[int]:
    pk = context.partition_key
    raw_file = "/data/raw/yellow_tripdata_2024-01.parquet"
    bootstrap_servers = "kafka:29092"
    topic = "taxi.trips.raw"

    context.log.info(f"Starting replay for partition {pk}")

    replay_args = {
        "file": raw_file,
        "rate": REPLAY_RATE_EVENTS_PER_SECOND,
        "bootstrap_servers": bootstrap_servers,
        "topic": topic,
        "result_dir": os.getenv("PRODUCER_RESULT_DIR", "/tmp/results"),
    }
    if pk == "outliers":
        replay_args["outliers"] = True
    else:
        replay_args["event_date"] = pk

    prod_result = replay(**replay_args)
    if prod_result.get("status") == "failed":
        raise RuntimeError(f"Producer failed: {prod_result.get('error')}")

    rows_published = prod_result.get("rows_sent", 0)
    producer_rate = prod_result.get("achieved_rate_rows_per_second")
    context.log.info(f"Published {rows_published} rows to Kafka at {producer_rate} rows/s")

    # Get Kafka end offsets after publication
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers)
    tp_list = [TopicPartition(topic, p) for p in [0, 1, 2]]
    target_end_offsets = consumer.end_offsets(tp_list)
    consumer.close()

    target_dict = {tp.partition: off for tp, off in target_end_offsets.items()}
    context.log.info(f"Target Kafka end offsets: {target_dict}")

    # Wait for bronze stream to catch up
    t0 = time.monotonic()
    timeout_seconds = 300
    caught_up = False
    committed = {}
    while time.monotonic() - t0 < timeout_seconds:
        committed = get_stream_committed_offsets()
        if all(committed.get(p, 0) >= target_dict.get(p, 0) for p in target_dict):
            caught_up = True
            break
        time.sleep(2)

    wait_time = round(time.monotonic() - t0, 3)
    if not caught_up:
        context.log.warning(f"Stream did not catch up within {timeout_seconds}s. Committed: {committed}, Targets: {target_dict}")

    # Query distinct bronze events in window from Thrift
    conn = hive.Connection(host="spark-thrift", port=10000, username="spark")
    cur = conn.cursor()
    if pk == "outliers":
        cur.execute(
            "select count(distinct event_id) from phase1.bronze.taxi_trips_raw "
            "where (to_date(event_time) < date '2024-01-01' or to_date(event_time) > date '2024-01-31' or event_time is null)"
        )
    else:
        cur.execute(
            f"select count(distinct event_id) from phase1.bronze.taxi_trips_raw "
            f"where to_date(event_time) = date '{pk}'"
        )
    distinct_bronze = cur.fetchone()[0]
    conn.close()

    expected_rows = EXPECTED_PARTITION_COUNTS.get(pk, 0)
    context.log.info(f"Partition {pk}: bronze distinct {distinct_bronze}, expected {expected_rows}")

    metadata = {
        "partition_key": pk,
        "configured_replay_rate_events_per_second": REPLAY_RATE_EVENTS_PER_SECOND,
        "rows_published": rows_published,
        "producer_rate_rows_per_second": producer_rate,
        "wait_time_seconds": wait_time,
        "stream_caught_up": caught_up,
        "bronze_distinct_event_ids": distinct_bronze,
        "expected_rows": expected_rows,
    }

    return Output(value=rows_published, metadata=metadata)


# 4. Stream Lag Check
@asset_check(
    asset=AssetKey(["bronze", "taxi_trips_raw"]),
    description="Verifies that bronze stream committed offsets cover current Kafka end offsets.",
)
def stream_lag_check() -> AssetCheckResult:
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers="kafka:29092")
    tp_list = [TopicPartition("taxi.trips.raw", p) for p in [0, 1, 2]]
    end_offsets = consumer.end_offsets(tp_list)
    consumer.close()

    target_dict = {tp.partition: off for tp, off in end_offsets.items()}
    committed = get_stream_committed_offsets()
    lag_per_partition = {p: max(0, target_dict.get(p, 0) - committed.get(p, 0)) for p in target_dict}
    total_lag = sum(lag_per_partition.values())

    return AssetCheckResult(
        passed=(total_lag == 0),
        metadata={
            "total_lag": total_lag,
            "lag_per_partition": lag_per_partition,
            "target_offsets": target_dict,
            "committed_offsets": committed,
        },
    )


# 5. Custom dbt Translator
PARTITIONED_MODELS = {
    "stg_trips",
    "trip_quality_rules",
    "silver_trips",
    "silver_trips_quarantine",
    "fact_trips",
    "dq_partition_metrics",
}

class TaxiPipelineDbtTranslator(DagsterDbtTranslator):
    def get_partitions_def(self, dbt_resource_props: Mapping[str, Any]) -> PartitionsDefinition | None:
        model_name = dbt_resource_props.get("name")
        if model_name in PARTITIONED_MODELS:
            return taxi_partitions_def
        return None


# 6. dbt Assets. Silver/DQ and Gold are separate definitions so the blocking
# quality check can complete before the fact asset's dbt op is allowed to run.
dbt_resource = DbtCliResource(project_dir=str(DBT_PROJECT_DIR))
DBT_REFERENCE_SELECT = "payment_type rate_code taxi_zone_lookup dim_date dim_payment_type dim_rate_code dim_zone"
DBT_SILVER_STAGE_SELECT = "stg_trips trip_quality_rules silver_trips silver_trips_quarantine dq_partition_metrics"
DBT_GOLD_STAGE_SELECT = "fact_trips"
DBT_MART_SELECT = "mart_daily_revenue_by_borough mart_hourly_demand_by_zone mart_top_pickup_zones_daily"
DBT_SELECT_BY_OP = {
    "dbt_reference_assets": DBT_REFERENCE_SELECT,
    "dbt_silver_stage_assets": DBT_SILVER_STAGE_SELECT,
    "dbt_gold_stage_assets": DBT_GOLD_STAGE_SELECT,
    "dbt_mart_assets": DBT_MART_SELECT,
}

DBT_DIM_SELECT = "dim_date dim_payment_type dim_rate_code dim_zone"


def dbt_select_for_op(op_name: str, job_name: str | None = None) -> str | None:
    """Return the model selector that keeps a dbt asset op inside its job selection."""
    if op_name == "dbt_reference_assets" and job_name == "reference_data_job":
        return DBT_DIM_SELECT
    return DBT_SELECT_BY_OP.get(op_name)


def _run_dbt_assets(context, dbt: DbtCliResource):
    dbt_args = ["build"]
    if context.has_partition_key:
        pk = context.partition_key
        if pk == "outliers":
            vars_dict = {"window_start": "outliers", "window_end": "outliers"}
        else:
            vars_dict = {"window_start": pk, "window_end": pk}
        dbt_args.extend(["--vars", json.dumps(vars_dict), "--exclude", "test_type:unit"])
    elif context.job_name == "reference_seed_job":
        dbt_args = ["seed", "--full-refresh"]
    elif context.job_name == "reference_data_job":
        # The clean-room reference run materializes dimensions before fact_trips
        # exists. Eager indirect selection would also execute fact_trips
        # relationship tests, which fail because their model is not present yet.
        # dagster-dbt injects the exact --select list for the subsetted job.
        dbt_args.extend(["--indirect-selection", "cautious"])

    # Explicitly labelled, one-shot Phase 4 failure-injection hook. A tagged
    # run fails the dbt asset once for the selected partition, then retries.
    fail_once_partition = context.run.tags.get("dagster/test_fail_once_partition")
    if context.has_partition_key and fail_once_partition == context.partition_key:
        marker = Path(f"/tmp/dagster-phase4-fail-once-{context.run_id}-{context.partition_key}")
        if not marker.exists():
            marker.write_text("injected once\n", encoding="utf-8")
            raise RuntimeError(
                f"PHASE4_TEST_HOOK: induced one-time dbt failure for partition {context.partition_key}"
            )
    
    yield from dbt.cli(dbt_args, context=context).stream()


@dbt_assets(
    manifest=MANIFEST_PATH,
    select=DBT_REFERENCE_SELECT,
    dagster_dbt_translator=TaxiPipelineDbtTranslator(),
    retry_policy=RetryPolicy(max_retries=2, delay=5),
)
def dbt_reference_assets(context, dbt: DbtCliResource):
    yield from _run_dbt_assets(context, dbt)


@dbt_assets(
    manifest=MANIFEST_PATH,
    select=DBT_SILVER_STAGE_SELECT,
    dagster_dbt_translator=TaxiPipelineDbtTranslator(),
    retry_policy=RetryPolicy(max_retries=2, delay=5),
)
def dbt_silver_stage_assets(context, dbt: DbtCliResource):
    yield from _run_dbt_assets(context, dbt)


@dbt_assets(
    manifest=MANIFEST_PATH,
    select=DBT_GOLD_STAGE_SELECT,
    dagster_dbt_translator=TaxiPipelineDbtTranslator(),
    retry_policy=RetryPolicy(max_retries=2, delay=5),
)
def dbt_gold_stage_assets(context, dbt: DbtCliResource):
    yield from _run_dbt_assets(context, dbt)


@dbt_assets(
    manifest=MANIFEST_PATH,
    select=DBT_MART_SELECT,
    dagster_dbt_translator=TaxiPipelineDbtTranslator(),
    retry_policy=RetryPolicy(max_retries=2, delay=5),
)
def dbt_mart_assets(context, dbt: DbtCliResource):
    yield from _run_dbt_assets(context, dbt)


# 7. Per-partition reconciliation check
@asset_check(
    asset=AssetKey(["silver", "silver_trips"]),
    description="Reconciliation: distinct bronze event_ids in window == silver + quarantine in window == expected count.",
)
def partition_reconciliation_check(context) -> AssetCheckResult:
    pk = context.partition_key if context.has_partition_key else "2024-01-15"
    expected = EXPECTED_PARTITION_COUNTS.get(pk, 0)

    conn = hive.Connection(host="spark-thrift", port=10000, username="spark")
    cur = conn.cursor()

    if pk == "outliers":
        cur.execute(
            "select count(distinct event_id) from phase1.bronze.taxi_trips_raw "
            "where (to_date(event_time) < date '2024-01-01' or to_date(event_time) > date '2024-01-31' or event_time is null)"
        )
        bronze_count = cur.fetchone()[0]
        cur.execute(
            "select count(1) from phase1.silver.silver_trips "
            "where (to_date(pickup_datetime) < date '2024-01-01' or to_date(pickup_datetime) > date '2024-01-31' or pickup_datetime is null)"
        )
        silver_count = cur.fetchone()[0]
        cur.execute(
            "select count(1) from phase1.silver.silver_trips_quarantine "
            "where (to_date(pickup_datetime) < date '2024-01-01' or to_date(pickup_datetime) > date '2024-01-31' or pickup_datetime is null)"
        )
        quarantine_count = cur.fetchone()[0]
    else:
        cur.execute(
            f"select count(distinct event_id) from phase1.bronze.taxi_trips_raw "
            f"where to_date(event_time) = date '{pk}'"
        )
        bronze_count = cur.fetchone()[0]
        cur.execute(
            f"select count(1) from phase1.silver.silver_trips "
            f"where to_date(pickup_datetime) = date '{pk}'"
        )
        silver_count = cur.fetchone()[0]
        cur.execute(
            f"select count(1) from phase1.silver.silver_trips_quarantine "
            f"where to_date(pickup_datetime) = date '{pk}'"
        )
        quarantine_count = cur.fetchone()[0]

    conn.close()

    total_silver_quarantine = silver_count + quarantine_count
    passed = (bronze_count == total_silver_quarantine == expected)

    return AssetCheckResult(
        passed=passed,
        metadata={
            "partition_key": pk,
            "bronze_distinct_event_ids": bronze_count,
            "silver_rows": silver_count,
            "quarantine_rows": quarantine_count,
            "silver_plus_quarantine": total_silver_quarantine,
            "expected_count": expected,
            "match": passed,
        },
    )


DQ_GATE_CONFIG_SCHEMA = {
    "override": Field(bool, default_value=False, description="Allow Gold after a breached quality check."),
    "override_reason": Field(str, is_required=False, description="Required when override is true; recorded in check metadata and run tags."),
}


@asset_check(
    asset=AssetKey(["staging", "dq_partition_metrics"]),
    name="dq_gate",
    description="Blocks the partition's Gold fact materialization when exact count, rate, or drift rules are breached.",
    blocking=True,
    config_schema=DQ_GATE_CONFIG_SCHEMA,
)
def dq_gate(context) -> AssetCheckResult:
    if not context.has_partition_key:
        raise RuntimeError("dq_gate requires one partition key")
    partition_key = context.partition_key
    thresholds_path = ROOT / "dbt/dq_thresholds.yml"
    if not thresholds_path.exists():
        raise RuntimeError("DQ threshold file not found: %s" % thresholds_path)
    # dq_thresholds.yml is emitted as JSON, which is a valid YAML 1.2 document;
    # stdlib JSON parsing avoids adding an unpinned runtime dependency.
    thresholds = json.loads(thresholds_path.read_text(encoding="utf-8"))
    from src.quality_gate import COUNT_METRICS, DRIFT_METRICS, RATE_METRICS

    columns = ["partition_key"] + list(COUNT_METRICS) + list(RATE_METRICS) + list(DRIFT_METRICS)
    conn = hive.Connection(host="spark-thrift", port=10000, username="spark")
    cur = conn.cursor()
    cur.execute(
        "select %s from phase1.staging.dq_partition_metrics where partition_key = '%s'"
        % (", ".join(columns), partition_key)
    )
    rows = cur.fetchall()
    cur.close()
    conn.close()
    metric_row = dict(zip(columns, rows[0])) if len(rows) == 1 else None

    config = context.op_execution_context.op_config or {}
    evaluation = evaluate_partition_gate(
        metric_row,
        thresholds,
        partition_key,
        override=bool(config.get("override", False)),
        override_reason=config.get("override_reason"),
    )
    reasons_json = json.dumps(evaluation["reasons"], sort_keys=True, default=str)
    dagster_run_id = context.op_execution_context.run_id
    run_tags = {
        "quality_gate": evaluation["status"],
        "quality_gate_reasons": reasons_json,
    }
    if evaluation["override"]:
        run_tags["quality_gate_override_reason"] = evaluation["override_reason"]
    context.instance.add_run_tags(dagster_run_id, run_tags)

    metadata = {
        "quality_gate": MetadataValue.text(evaluation["status"]),
        "partition_key": MetadataValue.text(partition_key),
        "reasons": MetadataValue.json(evaluation["reasons"]),
        "override": MetadataValue.bool(evaluation["override"]),
    }
    if evaluation["override"]:
        metadata["override_reason"] = MetadataValue.text(evaluation["override_reason"])
    for reason in evaluation["reasons"]:
        context.log.error(
            "DQ gate %s: observed=%s threshold=%s rule=%s"
            % (reason["metric"], reason["observed"], reason["threshold"], reason["rule"])
        )
    if evaluation["status"] == "blocked":
        context.log.error("quality_gate=blocked for %s; reasons=%s" % (partition_key, reasons_json))
    elif evaluation["status"] == "overridden":
        context.log.warning(
            "quality_gate=overridden for %s; override_reason=%s; reasons=%s"
            % (partition_key, evaluation["override_reason"], reasons_json)
        )
    return AssetCheckResult(passed=evaluation["status"] != "blocked", metadata=metadata)


# 8. Jobs
MART_KEYS = {
    AssetKey(["gold", "mart_daily_revenue_by_borough"]),
    AssetKey(["gold", "mart_hourly_demand_by_zone"]),
    AssetKey(["gold", "mart_top_pickup_zones_daily"]),
}

PARTITIONED_KEYS = {
    AssetKey(["bronze", "taxi_trips_raw"]),
    AssetKey(["staging", "stg_trips"]),
    AssetKey(["staging", "trip_quality_rules"]),
    AssetKey(["staging", "dq_partition_metrics"]),
    AssetKey(["silver", "silver_trips"]),
    AssetKey(["silver", "silver_trips_quarantine"]),
    AssetKey(["gold", "fact_trips"]),
}

partition_pipeline_job = define_asset_job(
    name="partition_pipeline_job",
    selection=AssetSelection.keys(*PARTITIONED_KEYS),
    partitions_def=taxi_partitions_def,
    description="Replays and builds partitioned dbt models (staging, silver, quarantine, fact) for a given partition.",
)

dbt_partition_job = define_asset_job(
    name="dbt_partition_job",
    selection=AssetSelection.keys(*{
        AssetKey(["staging", "stg_trips"]),
        AssetKey(["staging", "trip_quality_rules"]),
        AssetKey(["staging", "dq_partition_metrics"]),
        AssetKey(["silver", "silver_trips"]),
        AssetKey(["silver", "silver_trips_quarantine"]),
        AssetKey(["gold", "fact_trips"]),
    }),
    partitions_def=taxi_partitions_def,
    description="Builds the Silver/DQ stage, runs the blocking dq_gate, and then builds Gold without replaying Kafka events.",
)

dbt_gated_partition_job = define_asset_job(
    name="dbt_gated_partition_job",
    selection=AssetSelection.keys(*{
        AssetKey(["staging", "stg_trips"]),
        AssetKey(["staging", "trip_quality_rules"]),
        AssetKey(["staging", "dq_partition_metrics"]),
        AssetKey(["silver", "silver_trips"]),
        AssetKey(["silver", "silver_trips_quarantine"]),
        AssetKey(["gold", "fact_trips"]),
    }),
    partitions_def=taxi_partitions_def,
    description="DBT-only partition job; blocking dq_gate must pass or have a configured override before Gold runs.",
)

marts_job = define_asset_job(
    name="marts_job",
    selection=AssetSelection.keys(*MART_KEYS),
    description="Materializes all unpartitioned gold marts across all fact partitions.",
)

REFERENCE_KEYS = {
    AssetKey(["gold", "dim_date"]),
    AssetKey(["gold", "dim_payment_type"]),
    AssetKey(["gold", "dim_rate_code"]),
    AssetKey(["gold", "dim_zone"]),
}
REFERENCE_SEED_KEYS = {
    AssetKey(["default", "payment_type"]),
    AssetKey(["default", "rate_code"]),
    AssetKey(["default", "taxi_zone_lookup"]),
}
reference_seed_job = define_asset_job(
    name="reference_seed_job",
    selection=AssetSelection.keys(*REFERENCE_SEED_KEYS),
    description="Materializes dbt seed assets before dimensions and partition backfills.",
)
reference_data_job = define_asset_job(
    name="reference_data_job",
    selection=AssetSelection.keys(*REFERENCE_KEYS),
    description="Materializes dbt seeds and unpartitioned dimensions before partition backfills.",
)


# Definitions
defs = Definitions(
    assets=[
        yellow_tripdata_source,
        taxi_zone_lookup_source,
        bronze_replay,
        dbt_reference_assets,
        dbt_silver_stage_assets,
        dbt_gold_stage_assets,
        dbt_mart_assets,
    ],
    asset_checks=[
        stream_lag_check,
        partition_reconciliation_check,
        dq_gate,
    ],
    resources={
        "dbt": dbt_resource,
    },
    jobs=[
        partition_pipeline_job,
        dbt_partition_job,
        dbt_gated_partition_job,
        marts_job,
        reference_data_job,
        reference_seed_job,
    ],
)
