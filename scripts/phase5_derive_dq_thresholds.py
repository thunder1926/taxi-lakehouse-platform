"""Derive versioned Phase 5 thresholds and their documentation from the baseline."""

from __future__ import annotations

import json
import math
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List




ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.quality_gate import COUNT_METRICS, DRIFT_METRICS, RATE_METRICS
BASELINE_PATH = ROOT / "results/phase5_dq_metrics_baseline.json"
PARTITION_COUNTS_PATH = ROOT / "results/phase4_partition_counts.json"
THRESHOLDS_PATH = ROOT / "dbt/dq_thresholds.yml"
RULES_DOC_PATH = ROOT / "docs/DATA_QUALITY_RULES.md"
DERIVATION_RESULT_PATH = ROOT / "results/phase5_dq_threshold_derivation.json"
DAILY_KEYS = ["2024-01-%02d" % day for day in range(1, 32)]
OUTLIER_KEY = "outliers"
RATE_MULTIPLIER = 3.0
RATE_ABSOLUTE_FLOOR = 0.001
DRIFT_MULTIPLIER = 4.0
DRIFT_RELATIVE_DENOMINATOR_FLOOR = 1e-12


def _percent(value: float) -> str:
    return "%.8g%%" % (100.0 * value)


def _distribution_text(stat: Dict[str, Any]) -> str:
    return "min=%s; median=%s; p95=%s; max=%s" % (
        stat["min"], stat["median"], stat["p95"], stat["max"]
    )


def main() -> int:
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    count_source = json.loads(PARTITION_COUNTS_PATH.read_text(encoding="utf-8"))
    if baseline.get("status") != "passed" or count_source.get("status") != "passed":
        raise RuntimeError("input metrics baseline or Phase 4 partition counts are not passed")

    rows = baseline["partition_metrics"]
    row_by_key = {row["partition_key"]: row for row in rows}
    all_keys = DAILY_KEYS + [OUTLIER_KEY]
    if len(rows) != 32 or set(row_by_key) != set(all_keys):
        raise RuntimeError("metrics baseline must have exactly 31 daily partitions plus outliers")
    expected_counts = count_source["partition_counts"]
    exact_by_partition: Dict[str, Dict[str, int]] = {}
    for key in all_keys:
        row = row_by_key[key]
        if int(row["bronze_distinct_event_ids"]) != int(expected_counts[key]):
            raise RuntimeError(
                "%s bronze distinct count %s differs from phase4 expected count %s"
                % (key, row["bronze_distinct_event_ids"], expected_counts[key])
            )
        if int(row["silver_rows"]) + int(row["quarantine_rows"]) != int(row["bronze_distinct_event_ids"]):
            raise RuntimeError("%s silver plus quarantine does not equal bronze distinct IDs" % key)
        exact_by_partition[key] = {metric: int(row[metric]) for metric in COUNT_METRICS}

    outlier = row_by_key[OUTLIER_KEY]
    if int(outlier["silver_rows"]) != 0 or int(outlier["quarantine_rows"]) != int(expected_counts[OUTLIER_KEY]):
        raise RuntimeError("outliers must have zero silver rows and expected rows in quarantine")

    distributions = baseline["daily_distributions"]
    rates = {}
    for metric in RATE_METRICS:
        observed_max = float(distributions[metric]["max"])
        threshold = max(RATE_MULTIPLIER * observed_max, RATE_ABSOLUTE_FLOOR)
        rates[metric] = {
            "observed_max": observed_max,
            "threshold": threshold,
            "rule": "max(3 * observed maximum across 31 daily partitions, 0.001)",
        }

    drift = {"relative_denominator_floor": DRIFT_RELATIVE_DENOMINATOR_FLOOR}
    for metric in DRIFT_METRICS:
        median = float(distributions[metric]["median"])
        denominator = max(abs(median), DRIFT_RELATIVE_DENOMINATOR_FLOOR)
        relative_deviations = [
            abs(float(row[metric]) - median) / denominator
            for row in rows
            if row["partition_key"] in DAILY_KEYS and row[metric] is not None
        ]
        max_deviation = max(relative_deviations)
        drift[metric] = {
            "median": median,
            "max_relative_deviation": max_deviation,
            "allowed_relative_deviation": DRIFT_MULTIPLIER * max_deviation,
            "rule": "absolute relative deviation from the 31-day median <= 4 * observed maximum relative deviation",
        }

    thresholds = {
        "version": 1,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": {
            "metrics_baseline": "results/phase5_dq_metrics_baseline.json",
            "partition_counts": "results/phase4_partition_counts.json",
            "daily_partition_keys": DAILY_KEYS,
            "outliers_partition_key": OUTLIER_KEY,
        },
        "counts": {
            "rule": "exact equality to each observed per-partition baseline count",
            "expected_partition_counts": {key: int(expected_counts[key]) for key in all_keys},
            "exact_by_partition": exact_by_partition,
            "outliers_expectations": {
                "bronze_distinct_event_ids": int(expected_counts[OUTLIER_KEY]),
                "silver_rows": 0,
                "quarantine_rows": int(expected_counts[OUTLIER_KEY]),
            },
        },
        "rates": {
            "multiplier": RATE_MULTIPLIER,
            "absolute_floor": RATE_ABSOLUTE_FLOOR,
            "rule": "threshold = max(3 * observed daily maximum, 0.001)",
            **rates,
        },
        "drift": {
            "multiplier": DRIFT_MULTIPLIER,
            "rule": "allowed relative deviation is 4 times the largest observed relative deviation from the 31-day median",
            **drift,
        },
        "data_derivation_note": "Thresholds were derived from the same data they are checked against. Zero false positives on this baseline is by construction; detection power is exercised next with injected bad data.",
    }
    THRESHOLDS_PATH.write_text(json.dumps(thresholds, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    lines: List[str] = [
        "# Partition data-quality rules",
        "",
        "## Scope and derivation",
        "",
        "The gate evaluates one `dq_partition_metrics` row per event-date partition. The 31 daily thresholds below use the 31 daily partitions in `results/phase5_dq_metrics_baseline.json`; the separate `outliers` partition uses exact expectations. The thresholds were derived from the same data they are checked against, so zero false positives here is by construction. Detection power is tested next with injected bad data; this task does not run that demo.",
        "",
        "All exact per-partition count thresholds are versioned in `dbt/dq_thresholds.yml` and retain the observed values for each partition. Distribution columns below use min, median, linearly interpolated p95 at `p*(n-1)`, and max.",
        "",
        "## Count metrics",
        "",
        "Counts use exact equality to the observed per-partition baseline. `bronze_distinct_event_ids` must also match `results/phase4_partition_counts.json`; `silver_rows + quarantine_rows` must equal Bronze distinct IDs. The distribution is shown for every count threshold; the YAML contains the exact expected value by partition.",
        "",
        "| Metric | Observed daily distribution | Threshold and rationale |",
        "|---|---|---|",
    ]
    for metric in COUNT_METRICS:
        lines.append(
            "| `%s` | %s | Exact per-partition observed count in `dbt/dq_thresholds.yml`; count consistency is required. |"
            % (metric, _distribution_text(distributions[metric]))
        )
    lines.extend(
        [
            "",
            "## Exact count thresholds by partition",
            "Daily observed values below follow `2024-01-01` through `2024-01-31` in order; each value is also the exact threshold for that partition. The separate outliers value is listed in the last column.",
            "",
            "| Metric | Observed daily counts / exact thresholds (Jan 1 through Jan 31) | Outliers observed / threshold | Rule |",
            "|---|---|---:|---|",
        ]
    )
    for metric in COUNT_METRICS:
        daily_exact = ", ".join(str(int(row_by_key[key][metric])) for key in DAILY_KEYS)
        outlier_exact = int(row_by_key[OUTLIER_KEY][metric])
        lines.append("| `%s` | `%s` | %s | exact equality to observed per-partition count |" % (metric, daily_exact, outlier_exact))

    lines.extend(
        [
            "",
            "## Rate thresholds",
            "",
            "Each rate uses `max(3 * observed daily maximum, 0.001)`. The absolute floor is 0.1 percentage point when rendered as a percentage.",
            "",
            "| Metric | Observed daily maximum | Threshold | Rationale |",
            "|---|---:|---:|---|",
        ]
    )
    for metric in RATE_METRICS:
        spec = rates[metric]
        lines.append(
            "| `%s` | %s (%s) | %s (%s) | `max(3 * observed max, 0.001)` |"
            % (metric, spec["observed_max"], _percent(spec["observed_max"]), spec["threshold"], _percent(spec["threshold"]))
        )
    lines.extend(
        [
            "",
            "## Drift thresholds",
            "",
            "For each mean, compute `abs(value - daily_median) / max(abs(daily_median), 1e-12)`. The allowed relative deviation is four times the largest such deviation observed across the 31 daily partitions.",
            "",
            "| Metric | Observed median | Largest observed relative deviation | Allowed relative deviation | Rationale |",
            "|---|---:|---:|---:|---|",
        ]
    )
    for metric in DRIFT_METRICS:
        spec = drift[metric]
        lines.append(
            "| `%s` | %s | %s | %s | `4 * observed maximum relative deviation` |"
            % (metric, spec["median"], spec["max_relative_deviation"], spec["allowed_relative_deviation"])
        )
    lines.extend(
        [
            "",
            "## Outliers expectations",
            "",
            "| Metric | Observed / expected | Rule |",
            "|---|---:|---|",
            "| `bronze_distinct_event_ids` | %s | Exact Phase 4 source partition count |" % expected_counts[OUTLIER_KEY],
            "| `silver_rows` | 0 | No outlier event is accepted into Silver |",
            "| `quarantine_rows` | %s | Every outlier event is quarantined |" % expected_counts[OUTLIER_KEY],
            "",
            "Outliers do not use daily rate or drift thresholds because their intentional 100% quarantine rate and empty-Silver means are not comparable to ordinary January days.",
            "",
            "## Blocking behavior",
            "",
            "`dq_gate` is a blocking asset check on `staging/dq_partition_metrics`. A failed check records `quality_gate=blocked` and structured breach reasons (metric, observed value, threshold, and rule); Dagster must not materialize `gold/fact_trips` for that partition. An explicit override run requires a non-empty `override_reason`, records the override and reason, and allows Gold to proceed.",
            "",
            "Marts remain a separate job. A blocked partition is absent from marts because its fact partition was not updated.",
            "",
            "Threshold file: `dbt/dq_thresholds.yml`. Baseline evidence: `results/phase5_dq_metrics_baseline.json`.",
            "",
        ]
    )
    RULES_DOC_PATH.write_text("\n".join(lines), encoding="utf-8")
    summary = {
        "status": "passed",
        "threshold_file": str(THRESHOLDS_PATH.relative_to(ROOT)),
        "rules_doc": str(RULES_DOC_PATH.relative_to(ROOT)),
        "metrics_baseline": str(BASELINE_PATH.relative_to(ROOT)),
        "daily_partitions": len(DAILY_KEYS),
        "total_partitions": len(rows),
        "rate_metric_count": len(RATE_METRICS),
        "drift_metric_count": len(DRIFT_METRICS),
        "count_metric_count": len(COUNT_METRICS),
        "rate_thresholds": rates,
        "drift_thresholds": {key: value for key, value in drift.items() if key != "relative_denominator_floor"},
        "counts": thresholds["counts"],
        "outliers": thresholds["counts"]["outliers_expectations"],
        "same_data_caveat": thresholds["data_derivation_note"],
    }
    DERIVATION_RESULT_PATH.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({"status": summary["status"], "threshold_file": summary["threshold_file"], "rules_doc": summary["rules_doc"], "result": str(DERIVATION_RESULT_PATH.relative_to(ROOT))}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
