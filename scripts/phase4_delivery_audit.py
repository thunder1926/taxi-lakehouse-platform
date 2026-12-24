import json
from pathlib import Path
from datetime import datetime, timezone
# Historical aggregate of the complete private Phase 4 evidence set. Some raw/large inputs are omitted from the public export; see docs/PUBLISHING_NOTES.md.
from phase4_audit_utils import expected_partition_order

R=Path('results')
def read(n): return json.loads((R/n).read_text(encoding='utf-8-sig'))
state=read('phase4_runner_state.json'); runner=read('phase4_backfill_state_audit.json')
order=expected_partition_order()
full=read('phase4_full_backfill.json'); final=read('phase4_final_baseline_parity.json')
rerun=read('phase4_partition_rerun.json'); dupes=read('phase4_partition_replay_dupes.json'); induced=read('phase4_induced_failure.json')
memory=read('phase4_backfill_memory_summary.json'); graph=read('phase4_asset_graph.json'); metadata=read('phase4_partition_metadata.json')
pytest=read('phase4_pytest.json'); env=read('phase4_final_environment.json'); marts=read('phase4_marts_materialization.json')
checks={
 '32_state_entries':len(state['partitions'])==32,
 'requested_reverse_chronological_order':list(state['partitions'])==order and runner['partition_order']==order,
 'all_32_state_and_dagster_runs_passed':runner['status']=='passed' and runner['all_partitions_meet_both_conditions'] and len(runner['mismatches'])==0,
 'marts_after_last_partition':marts['status']=='passed' and marts['marts_started_after_last_partition'] and marts['all_three_marts_materialized'],
 'six_tables_identical_after_backfill':full['status']=='passed' and full['comparison']['all_identical'],
 'bronze_invariants_after_backfill':full['bronze_invariants']['status']=='passed',
 'two_partition_reruns_unchanged':rerun['status']=='passed' and all(x['all_unchanged'] for x in rerun['runs']),
 'duplicate_replay_invariants':dupes['status']=='passed' and dupes['bronze_rows_increased_by']==77033 and dupes['bronze_distinct_event_ids_unchanged'],
 'induced_failure_retry_and_rerun':induced['status']=='passed' and induced['retry_attempts_observed']==1,
 'six_tables_identical_after_4_5b_to_d':final['status']=='passed' and final['all_identical'],
 'memory_samples_nonzero':memory['sample_count']>0,
 'whole_stack_inside_vm':memory['whole_stack_inside_docker_vm'],
 'graph_loaded_18_no_spikes_probes':graph['asset_count']==18 and all(x['load_status']=='LOADED' and x['error'] is None for x in graph['locations']) and graph['forbidden_spike_or_probe_assets']==[],
 'partition_metadata_exported':metadata['status']=='passed' and metadata['partition_count']==32 and metadata['materialization_count']>0,
 'pytest_passed':pytest['status']=='passed' and pytest['exit_code']==0,
 'docker_server_and_memory_gate':env['docker_server_version'] and env['docker_mem_total_bytes']>=9.5*(1024**3)
}
files=['phase4_runner_state.json','phase4_backfill_state_audit.json','phase4_backfill_batch_1.json','phase4_backfill_batch_2.json','phase4_backfill_batch_3.json','phase4_backfill_batch_4.json','phase4_baseline.json','phase4_backfill_baseline_actual.json','phase4_full_backfill.json','phase4_full_backfill_failed_attempt.json','phase4_bronze_invariants.json','phase4_marts_materialization.json','phase4_partition_rerun.json','phase4_partition_rerun_after_1.json','phase4_partition_rerun_after_2.json','phase4_partition_replay_dupes.json','phase4_partition_replay_dupes_before_bronze.json','phase4_partition_replay_dupes_after.json','phase4_induced_failure.json','phase4_final_baseline_actual.json','phase4_final_baseline_parity.json','phase4_backfill_memory_summary.json','phase4_asset_graph.json','phase4_partition_metadata.json','phase4_pytest.json','phase4_final_environment.json']
out={'status':'passed' if all(checks.values()) else 'failed','generated_at_utc':datetime.now(timezone.utc).isoformat(),'checks':checks,'all_checks_passed':all(checks.values()),
 'partition_count':len(state['partitions']),'partition_order':order,'backfill_wall_seconds':full['backfill_wall_seconds'],'partition_duration_seconds':full['partition_duration_seconds'],
 'baseline_comparisons':{'after_backfill':full['comparison']['tables'],'after_4_5b_to_d':final['tables']},
 'bronze_after_duplicate_replay':{'rows':dupes['bronze_after']['rows'],'distinct_kafka_coordinates':dupes['bronze_after']['distinct_kafka_coordinates'],'distinct_event_ids':dupes['bronze_after']['distinct_event_ids'],'rows_added':dupes['bronze_rows_increased_by']},
 'memory_summary':{'sample_count':memory['sample_count'],'docker_mem_total_bytes':memory['docker_vm_mem_total_bytes'],'max_sampled_container_usage_sum_mib':memory['max_sampled_container_usage_sum_mib'],'container_peaks_mib':{k:v['peak_mib'] for k,v in memory['containers'].items()},'seaweedfs':memory['seaweedfs_memory_stat'],'sampling_intervals':memory['sampling_interval_seconds'],'oom_killed_any':memory['oom_killed_any'],'restart_counts':{x['container']:x['restart_count'] for x in memory['container_states_after_backfill']}},
 'asset_count':graph['asset_count'],'partition_materialization_count':metadata['materialization_count'],'pytest_summary_line':pytest['summary_line'],'pytest_environment':pytest['environment'],'pytest_python_version':pytest['python_version'],'result_files':['results/'+x for x in files]}
Path('results/phase4_delivery_audit.json').write_text(json.dumps(out,indent=2)+'\n',encoding='utf-8')
print(json.dumps({'status':out['status'],'failed_checks':[k for k,v in checks.items() if not v],'partition_count':out['partition_count'],'backfill_wall_seconds':out['backfill_wall_seconds'],'pytest':out['pytest_summary_line']},separators=(',',':')))
