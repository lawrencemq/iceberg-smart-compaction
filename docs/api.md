# API reference

All public names are importable from `iceberg_smart_compaction`.

## Functions

### `plan_compaction(table, temperature=None, *, spark=None, config=None, snapshot_id=None, **overrides) -> CompactionPlan`

Read a table's metadata and decide which partitions to compact. `table` can be:

- a `pyiceberg.table.Table`;
- a table name with `spark=SparkSession`;
- an iterable of `PartitionStats` or of `FileInfo`.

`temperature` is a float in `[0, 1]` or a preset name. `overrides` are
`CompactionConfig` fields.

### `rank_partitions(table, temperature=None, *, spark=None, config=None, snapshot_id=None, **overrides) -> list[PartitionImpact]`

Every partition, most important first, with the predicted effect of compacting it.
Takes the same arguments as `plan_compaction`.

### `load_partition_stats(table, ...) -> (stats, config, table_name, partition_columns)`

The reading half of `plan_compaction`. Use it to evaluate or sweep without re-reading.

### `recommend(stats, config=None, *, table_name=None, partition_columns=None) -> CompactionPlan`

### `rank_stats(stats, config=None) -> list[PartitionImpact]`

Engine-agnostic cores working on `PartitionStats`.

### `aggregate_files(files, min_file_size, max_file_size) -> list[PartitionStats]`

## Classes

### `CompactionPlan`

A sequence of recommended `PartitionRecommendation`s (best first). It also has:

| member | |
|---|---|
| `evaluated` | every partition, chosen or not |
| `partitions` | recommended partitions as `dict`s |
| `partition_keys` | as `PartitionKey`s |
| `total_rewrite_bytes`, `total_files_removed`, `total_compaction_cost`, `total_benefit_per_scan` | |
| `summary()`, `to_dict()`, `to_json()` | |
| `where_clauses()` | one Spark SQL predicate per recommendation |
| `to_spark_sql(catalog=None, table=None, options=None, include_size_options=True)` | `CALL … rewrite_data_files` statements |
| `config` | the `CompactionConfig` used, with file sizes resolved |

### `PartitionRecommendation`

`partition`, `recommended`, `reasons: list[Reason]`, `score`, `break_even_scans`,
`benefit_per_scan`, `compaction_cost`, `rewrite_bytes`, `files_before`, `files_after`,
`files_removed`, `fragmentation_zscore`, `skipped_because`, `stats`, `to_dict()`.

### `PartitionImpact`

`partition`, `importance`, `priority: Priority`, `files_before`, `files_after`,
`files_removed`, `file_count_reduction`, `mean_file_size_before`, `mean_file_size_after`,
`mean_file_size_change`, `delete_files_before`, `delete_files_after`,
`scan_cost_reduction`, `benefit_per_scan`, `compaction_cost`, `break_even_scans`,
`rewrite_bytes`, `recommended`, `reasons`, `skipped_because`, `to_dict()`.

### `Priority`

`CRITICAL` (≥ 50 % scan-cost reduction, repays in ≤ 2 scans), `HIGH` (≥ 20 %, ≤ 10),
`MEDIUM` (≥ 5 %, ≤ 50), `LOW` (any benefit), `NONE`.

### `Reason`

`SMALL_FILES`, `FRAGMENTATION_OUTLIER`, `DELETE_FILES`, `LARGE_FILES`.

### `CompactionConfig`

See [configuration](configuration.md). `threshold(name)`, `resolved()`,
`with_temperature(t)`, `from_temperature(t, **kw)`, `with_table_properties(props)`,
`is_auto(name)`, `file_size_source`.

### `PartitionStats`, `FileInfo`, `PartitionKey`, `FileContent`, `PartitionField`

Data model. `PartitionKey.of({"day": "2024-01-01"}, spec_id=0)` builds a key.

## Modules

| module | |
|---|---|
| `iceberg_smart_compaction.evaluate` | `evaluate_plan`, `evaluate_baseline`, `sweep`, `simulate_files_after`, `Evaluation` |
| `iceberg_smart_compaction.simulate` | `generate_table`, `ARCHETYPES`, `DEFAULT_MIX`, `archetype_of` |
| `iceberg_smart_compaction.viz` | `plot_*` chart functions |
| `iceberg_smart_compaction.sql` | `where_clause`, `field_predicate`, `sql_literal`, `rewrite_data_files_sql` |
| `iceberg_smart_compaction.cost` | `scan_cost`, `estimate_rewrite`, `RewriteEstimate` |
| `iceberg_smart_compaction.sources.pyiceberg` | `partition_stats_from_pyiceberg`, `partition_stats_from_arrow`, `partition_fields` |
| `iceberg_smart_compaction.sources.spark` | `partition_stats_from_spark`, `aggregate_files_dataframe`, `partition_fields_from_spark` |
