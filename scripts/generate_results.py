from __future__ import annotations
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"

def read(name):
    return json.loads((RESULTS / name).read_text(encoding="utf-8-sig"))

def row(label, value, unit, source, key, caveat):
    return {"label":label,"value":value,"unit":unit,"source":source,"key":key,"caveat":caveat}

def build_rows():
    rows=[]
    o=read("phase4_full_month_reload.json")
    rows += [row("Full-month Bronze input",o["expected_rows"],"events","phase4_full_month_reload.json","expected_rows","The clean rerun verified the same row count and offset invariants."),
      row("Full-month publish duration",o["producer"]["elapsed_seconds"],"seconds","phase4_full_month_reload.json","producer.elapsed_seconds","One producer run; host and Docker scheduling affect elapsed time."),
      row("Full-month publish rate",o["producer"]["achieved_rate_rows_per_second"],"events/s","phase4_full_month_reload.json","producer.achieved_rate_rows_per_second","One measured run; not a production capacity claim."),
      row("Full-month drain duration",o["drain_elapsed_seconds"],"seconds","phase4_full_month_reload.json","drain_elapsed_seconds","Drain includes the observed stream catch-up interval."),
      row("Full-month drain rate",round(o["expected_rows"]/o["drain_elapsed_seconds"],3),"events/s","phase4_full_month_reload.json","expected_rows / drain_elapsed_seconds","Derived from one full-month drain run." )]
    backlog=read("phase4_backlog_steady_state_summary.json"); durations=[]
    for i in range(1,4):
      x=backlog["runs"][i-1]; count=read(f"phase4_backlog_merge_count_run_{i}.json"); durations.append(count["elapsed_seconds"])
      rows.append(row(f"MERGE backlog trial {i} steady-state rate",round(x["steady_state_rows_per_second"],3),"rows/s","phase4_backlog_steady_state_summary.json",f"runs[{i-1}].steady_state_rows_per_second","Derived from the selected saturated-batch window; the raw batch sample is omitted, see PUBLISHING_NOTES."))
    rows.append(row("MERGE backlog median steady-state rate",round(backlog["median_steady_state_rows_per_second"],3),"rows/s","phase4_backlog_steady_state_summary.json","median_steady_state_rows_per_second","Median of three measured steady-state windows; raw samples are omitted."))
    for i,x in enumerate(durations,1): rows.append(row(f"MERGE 1,000,000-row drain trial {i}",round(x,3),"seconds",f"phase4_backlog_merge_count_run_{i}.json","elapsed_seconds","Whole-drain duration for one trial; the compact count result cross-checks the omitted detailed capture."))
    append_summary=read("phase3_bottleneck_evidence.json")
    rows.append(row("Earlier append-based median steady-state rate",round(append_summary["median_drain_rows_per_second"],3),"rows/s","phase3_bottleneck_evidence.json","median_drain_rows_per_second","Earlier append-based median; detailed raw capture omitted, and this is historical laptop context."))
    b=read("phase4_full_backfill.json")
    rows += [row("Backfill partitions completed",b["partition_count"],"partitions","phase4_full_backfill.json","partition_count","Run state records reverse chronology with outliers in the middle."),row("Backfill wall time",b["backfill_wall_seconds"],"seconds","phase4_full_backfill.json","backfill_wall_seconds","Four sequential runner batches; excludes later rerun experiments."),row("Backfill per-partition duration minimum",b["partition_duration_seconds"]["minimum"],"seconds","phase4_full_backfill.json","partition_duration_seconds.minimum","Observed range across the 32 recorded partitions."),row("Backfill per-partition duration maximum",b["partition_duration_seconds"]["maximum"],"seconds","phase4_full_backfill.json","partition_duration_seconds.maximum","Observed range across the 32 recorded partitions."),row("Six-table parity",f"{sum(t['identical'] for t in b["comparison"]["tables"].values())}/{len(b["comparison"]["tables"])} identical","tables identical","phase4_full_backfill.json","comparison.tables[*].identical","The comparison checks row counts and business-column checksums." )]
    d=read("phase4_partition_replay_dupes.json")
    rows += [row("Bronze rows before duplicate replay",d["bronze_before"]["rows"],"rows","phase4_partition_replay_dupes.json","bronze_before.rows","Baseline before replaying this partition."),row("Bronze rows after duplicate replay",d["bronze_after"]["rows"],"rows","phase4_partition_replay_dupes.json","bronze_after.rows","Bronze retains duplicate event IDs at new Kafka coordinates."),row("Bronze distinct event IDs before duplicate replay",d["bronze_before"]["distinct_event_ids"],"event IDs","phase4_partition_replay_dupes.json","bronze_before.distinct_event_ids","Baseline before replaying this partition."),row("Bronze distinct event IDs after duplicate replay",d["bronze_after"]["distinct_event_ids"],"event IDs","phase4_partition_replay_dupes.json","bronze_after.distinct_event_ids","Distinct IDs remain stable while coordinate rows increase." )]
    for table,x in d["silver_quarantine_fact"].items():
      rows.append(row(f"{table} unchanged after duplicate replay",x["row_count_unchanged"] and x["business_hash_unchanged"] and x["identical"],"boolean","phase4_partition_replay_dupes.json",f"silver_quarantine_fact.{table}.row_count_unchanged + business_hash_unchanged","Whole-table count and business checksum compared before and after."))
    idem=read("phase4_default_path_idempotency.json")
    rows.append(row("Default-path idempotency parity",idem["all_tables_match_baseline"],"boolean","phase4_default_path_idempotency.json","all_tables_match_baseline","Whole-table counts and business checksums matched the stored baseline."))
    layer=read("phase3_layer_counts.json")
    for name,k in [("bronze","bronze"),("silver","silver"),("quarantine","quarantine"),("fact","fact")]: rows.append(row(f"{name.title()} layer rows",layer[k]["row_count"],"rows","phase3_layer_counts.json",f"{k}.row_count","Snapshot from the Phase 3 layer-count run."))
    rows.append(row("Quarantine share",round(layer["quarantine_share_of_deduplicated_rows"]*100,6),"percent","phase3_layer_counts.json","quarantine_share_of_deduplicated_rows × 100","Share is based on deduplicated staging rows."))
    for rule,n in layer["per_rule_violation_counts"].items(): rows.append(row(f"Hard-rule violations: {rule}",n,"rows","phase3_layer_counts.json",f"per_rule_violation_counts.{rule}","Counts violations; one quarantined row can violate multiple rules."))
    comp=read("phase2_compaction.json")
    for stage,title in [("before","Before compaction"),("after","After compaction")]:
      x=comp[stage]
      for key,label,unit in [("data_file_count","data files","files"),("snapshot_count","snapshots","snapshots"),("aggregate_query_median_seconds","aggregate-query median","seconds")]: rows.append(row(f"Compaction {title.lower()} {label}",x[key],unit,"phase2_compaction.json",f"{stage}.{key}","Single compaction experiment; query median uses three repetitions."))
    val=read("phase5_validation_matrix.json"); s=val["summary"]["v1"]
    rows += [row("Held-out v1 detection",f"{s['true_positives']}/{s['expected_positive']}","expected blocks","phase5_validation_matrix.json","summary.v1.true_positives / expected_positive","Expectation registered before the held-out run; cases use sampled subsets, not full days."),row("Held-out v1 false positives",f"{s['false_positive_count']}/{s['expected_negative']}","expected negatives","phase5_validation_matrix.json","summary.v1.false_positive_count / expected_negative","V1 is the default threshold set; cases are sampled, not full days.")]
    hard=[c["case_id"] for c in val["cases"] if c["scenario"] in {"dropoff_before_pickup","invalid_location_id","pickup_shifted_out_of_month","null_pickup_datetime","null_payment_type"} and c["severity"].get("percent")==1 and c["v1"]["decision"]=="blocked"]
    rows.append(row("Hard-rule held-out cases blocked at 1%",len(hard),"cases","phase5_validation_matrix.json","cases[].scenario + severity.percent + v1.decision","The default gate blocked all observed 1% cases in the listed zero-baseline hard-rule categories."))
    disposition="adopted" if val["v2_adopted_as_default"] else "rejected"
    rows.append(row("V2 threshold disposition",disposition,"status","phase5_validation_matrix.json","v2_adopted_as_default + summary.v2.false_positive_count","Post-hoc v2 blocked every expected negative, including the clean controls; it remains non-default."))
    res=read("phase5_stream_resilience.json"); ev={x["event"]:x for x in res["events"]}
    rows += [row("Controlled dependency outage",ev["outage_observed_90s"]["details"]["seconds"],"seconds","phase5_stream_resilience.json","events[outage_observed_90s].details.seconds","A controlled catalog outage, not an actual laptop sleep/wake event."),row("Dependency retry attempts during outage",ev["outage_observed_90s"]["details"]["attempt_count"],"attempts","phase5_stream_resilience.json","events[outage_observed_90s].details.attempt_count","Retry count observed during the outage window."),row("Stream RestartCount before outage",ev["updated_container_ready_before_outage"]["details"]["restart_count"],"restarts","phase5_stream_resilience.json","events[updated_container_ready_before_outage].details.restart_count","Recorded immediately before the controlled outage."),row("Stream RestartCount during outage",ev["outage_observed_90s"]["details"]["restart_count"],"restarts","phase5_stream_resilience.json","events[outage_observed_90s].details.restart_count","Count observed through the outage window."),row("Stream RestartCount after recovery",ev["recovered_and_running"]["details"]["restart_count"],"restarts","phase5_stream_resilience.json","events[recovered_and_running].details.restart_count","Recorded after dependencies returned and the stream recovered." )]
    eq=read("phase4_producer_equivalence_v2.json")
    rows.append(row("Producer environment equivalence",f"{sum(x['identical'] for x in eq['cases'].values())}/{len(eq['cases'])}","cases identical","phase4_producer_equivalence_v2.json","cases[*].identical","Byte-for-byte checks cover partition, outliers, and the first 10,000 rows."))
    rows.append(row("Equivalent producer event count",sum(x["expected_count"] for x in eq["cases"].values()),"events across cases","phase4_producer_equivalence_v2.json","sum(cases[*].expected_count)","The same event is compared across images within each case."))
    for name,x in eq["cases"].items(): rows.append(row(f"Equivalent producer events: {name}",x["expected_count"],"events","phase4_producer_equivalence_v2.json",f"cases.{name}.expected_count","Count of rows compared byte-for-byte across the two images."))
    sd=read("phase5_schema_diff_2024_vs_2025.json")
    rows.append(row("2025 source columns added",", ".join(x["column"] for x in sd["diff"]["added"]) or "none","columns","phase5_schema_diff_2024_vs_2025.json","diff.added[*].column","January 2025 was compared with January 2024; only the documented file pair was examined."))
    rows.append(row("Bronze handling of added field","dropped from contract columns","behavior","phase5_2025_parser_probe.json","base_2025_events.bronze.unknown_cbd_field_present_in_bronze_projection","Parser output contains only contract columns; schema evolution is not implemented."))
    mem=read("phase4_backfill_memory_summary.json")
    for name,x in mem["containers"].items(): rows.append(row(f"Peak container memory: {name}",x["peak_mib"],"MiB","phase4_backfill_memory_summary.json",f"containers.{name}.peak_mib","Sampler interval varied; peak resolution is limited by the measured cadence in the source summary."))
    return rows

def render(rows):
    mem=read("phase4_backfill_memory_summary.json"); machine=read("phase2_machine_spec.json"); gib=mem["docker_vm_mem_total_bytes"]/(1024**3); cpus=machine["docker_engine_cpu_cores"]; lines=["# Results","",f"Measured on one Windows laptop under Docker Desktop (Docker VM about {gib:.1f} GiB, {cpus} vCPUs); single run unless a trial count is given; not production numbers.","","Environment sources: Docker VM capacity from `phase4_backfill_memory_summary.json` (`docker_vm_mem_total_bytes`); CPU count from `phase2_machine_spec.json` (`docker_engine_cpu_cores`).","","Each row includes its unit, source JSON and key, and a caveat. Rows whose evidence was excluded for size are marked as omitted.","","| Measurement | Value | Unit | Source file and key | Caveat |","|---|---:|---|---|---|"]
    for x in rows:
      val=str(x['value']).replace('|','\\|'); lines.append(f"| {x['label']} | {val} | {x['unit']} | `{x['source']}` · `{x['key']}` | {x['caveat']} |")
    lines += ["","## Source omissions","","Raw memory samples and large drain artifacts were excluded from this export; this page uses retained summary JSON where available. See [Publishing notes](PUBLISHING_NOTES.md)."]
    return "\n".join(lines)+"\n"

def main():
    rows=build_rows(); out=ROOT/"docs"/"RESULTS.md"; out.write_text(render(rows),encoding="utf-8");print(f"wrote {out.relative_to(ROOT)}: {len(rows)} rows")
if __name__=="__main__": main()


