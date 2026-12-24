# Source schema changes: current behavior and recommended policy

## Demonstrated January 2025 change

The official January 2025 Yellow Taxi Parquet adds `cbd_congestion_fee` (`double`) to the January 2024 schema. No columns were removed, renamed, or changed type. NYC TLC says this field was added for 2025 files and documents it as the per-trip Congestion Relief Zone charge beginning January 5, 2025: [TLC trip record data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) and [Yellow Taxi data dictionary PDF](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf). The dictionary spells `airport_fee` lowercase, while both Parquet files spell it `Airport_fee`; this is a documentation capitalization difference, not a file-to-file schema change.

The producer currently preserves all Parquet keys in its JSON event, adds `event_id`, `event_time`, and fixed `schema_version=1`, and does not project through the event contract. The Spark parser uses the fixed contract schema. It silently omits unknown fields from the bronze struct, so valid Bronze rows lose `cbd_congestion_fee`. The producer dry run and parser probe used a 10,000-row sample; the 2025 probe included the added field, and the parser accepted all events with no contract-field nulls. With an extra JSON field and `event_id` removed, all tested events went to rejects as `missing_event_id`; the raw reject payload retained both unknown fields. Evidence: `results/phase5_2025_producer_mapping.json` and `results/phase5_2025_parser_probe.json`.

The dbt demo copied 3,000 real 2024 Bronze rows into `demo_bronze`, added `cbd_congestion_fee`, and appended 3,000 2025 producer events. The production `stg_trips` model explicitly projects contract columns and does not select the added field; its Silver and quarantine descendants therefore had no schema change under any tested mode. The isolated incremental probe selected all demo Bronze columns to exercise dbt's schema handling. It used the real dbt-spark adapter and demo Iceberg tables, without writing real schemas. See `results/phase5_schema_evolution_demo.json` for per-mode outcomes and `results/phase5_schema_evolution_demo_*cleanup.json` for recorded demo row counts before cleanup.

## Change types and policy

| Change | What happens today (demonstrated evidence) | Main risk | Recommended handling (not implemented unless stated) |
|---|---|---|---|
| Added field | Producer JSON preserves it; fixed Spark parsing schema ignores it; valid Bronze stores only contract fields and silently loses it. In the dbt demo, `ignore` kept the probe target without the field; `append_new_columns` and `sync_all_columns` added it, with nulls in old rows and values in new rows. | Silent loss before Bronze; downstream consumers cannot recover the value. | Preserve the raw JSON or add a rescued-data column to Bronze, review and version the contract, then deliberately choose dbt schema behavior. These are recommendations, not current behavior. |
| Removed field | The producer does not synthesize missing source keys. The tested parser case removed required `event_id`; it routed every event to rejects with `missing_event_id`. Other source-field removals were not injected in this task. | Required envelope fields produce rejects; nullable fields may become null and affect quality rules. | Run the drift check before replay, classify required versus optional fields, and add explicit compatibility tests. Recommendation only. |
| Renamed field | No rename occurred in the 2024/2025 files. The checker reports case-insensitive matches as rename candidates; parser behavior for a renamed production field was not exercised. | Old name becomes absent and new name is unknown, creating nulls and/or silent loss. | Treat as a breaking contract change: support both names in an explicit mapping and version it. Recommendation only. |
| Type change | No common-column type change occurred. The checker compares source physical types with the producer's effective JSON contract types; a live parser type-change case was not run. | Conversion errors, nulls, or altered values. | Reject unreviewed type drift before replay; add explicit conversion and value-range tests before accepting it. Recommendation only. |
| New `schema_version` | Producer currently writes fixed version `1`; no new version is selected from Parquet schema, and the parser uses the one fixed contract. A second version was not exercised. | A producer can emit an unrecognized payload while appearing to use the old contract. | Route parsing and validation by `schema_version`, retain compatibility readers, and test mixed-version input. Recommendation only. |

## dbt setting results

The real incremental Silver and quarantine models omit `on_schema_change`, so they use dbt's default `ignore`. In the demo, the actual staging/Silver/quarantine selections succeeded under all four configured values (`ignore`, `append_new_columns`, `sync_all_columns`, `fail`), because the explicit staging projection did not expose the new source column. The separate all-columns incremental probe showed:

| Setting | Probe result | New column downstream | Existing rows | Old Silver/quarantine checksums |
|---|---|---|---|---|
| `ignore` | Succeeded | No | New rows were inserted with no target column for the field | Unchanged |
| `append_new_columns` | Succeeded | Yes | 3,000 old rows have null; 3,000 new rows have values | Unchanged |
| `sync_all_columns` | Succeeded | Yes | 3,000 old rows have null; 3,000 new rows have values | Unchanged |
| `fail` | Failed as configured | No | Existing probe rows remained; no new rows inserted | Unchanged |

The `fail` run returned dbt compilation error: “The source and target schemas on this incremental model are out of sync!” It reported `Source columns not in target: [<SparkColumn cbd_congestion_fee (double)>]`, `Target columns not in source: []`. The measured old-row cohort used the original `taxi.trips.raw` marker; it was 2,913 Silver rows and zero quarantine rows in this 3,000-row Bronze sample. Counts and hashes are in the result file. The probe and model results demonstrate dbt behavior for this one additive field, not general schema-evolution support.

## Drift check placement

`scripts/check_source_schema.py` compares a Parquet file with `src/contract/event_schema.py::EVENT_FIELDS`, accounting for producer-generated envelope fields and the producer's type conversions. It reports added, missing, case-insensitive renamed-candidate, and type-changed columns. It is not wired into Dagster. Recommended future placement: a source asset check before the replay asset starts, where a drift report can block replay until the contract change is reviewed. This integration is not implemented.

The observed 2025 drift result is saved in `results/phase5_schema_drift_check.json`: 2024 is identical; 2025 has one added field, `cbd_congestion_fee`. The detector and fixture-only tests do not make the pipeline schema-evolution capable. The policy and handling recommendations above are not implemented.
