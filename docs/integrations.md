# Integrations

## pyiceberg

```python
from pyiceberg.catalog import load_catalog
from iceberg_smart_compaction import plan_compaction

table = load_catalog("prod").load_table("analytics.events")
plan = plan_compaction(table)
```

- Uses `table.inspect.files()`, which reads manifests only. No data files are opened.
- Aggregation runs in pyarrow (`group_by`), so tables with hundreds of thousands of files
  are fine.
- `snapshot_id=` analyses the table as of an earlier snapshot.
- Partition specs (including evolved ones) are read from `table.specs()`, so `WHERE`
  predicates use the right source columns and transforms.

Lower-level: `iceberg_smart_compaction.sources.pyiceberg.partition_stats_from_pyiceberg(table, config)`
and `partition_stats_from_arrow(arrow_table, config)` for any Arrow table shaped like the
`files` metadata table.

## Spark

```python
plan = plan_compaction("prod.analytics.events", spark=spark)
```

- Aggregates `SELECT * FROM <table>.files` **inside Spark** (`groupBy(spec_id, partition)`),
  so only one row per partition reaches the driver.
- `snapshot_id=` uses `VERSION AS OF`.
- Partition transforms are discovered from `DESCRIBE TABLE` and matched to partition field
  names by Iceberg's default naming (`ts_day`, `id_bucket`, ...). Fields it can't match are
  treated as identity.

Lower-level: `iceberg_smart_compaction.sources.spark.aggregate_files_dataframe(df, config)`
for any DataFrame shaped like the `files` table.

## Executing the plan

### Spark SQL

```python
for stmt in plan.to_spark_sql(catalog="prod", options={"partial-progress.enabled": "true"}):
    spark.sql(stmt).show()
```

produces

```sql
CALL prod.system.rewrite_data_files(
  table => 'analytics.events',
  where => 'region = \'us\' AND (ts >= TIMESTAMP \'2024-01-01 00:00:00\' AND ts < TIMESTAMP \'2024-01-02 00:00:00\')',
  options => map('target-file-size-bytes', '268435456', 'min-file-size-bytes', '134217728',
                 'max-file-size-bytes', '536870912', 'min-input-files', '2',
                 'partial-progress.enabled', 'true'))
```

- If `catalog` is omitted, the first part of a three-part table name is used.
- Partitions recommended for **delete files** get `delete-file-threshold => 1`, so the
  rewrite applies them.
- The plan's target/min/max file sizes and `min_input_files` are always passed, so
  Iceberg rewrites the files the plan counted. Otherwise Iceberg's own defaults
  (minimum 75 % of target, at least 5 input files) can rewrite more or fewer. Your
  `options` take precedence; `include_size_options=False` leaves them out.

### Transform translation

| transform | predicate on the source column |
|---|---|
| identity | `col = value` (`col IS NULL` for null) |
| `year`, `month`, `day`, `hour` | half-open timestamp range; run with `spark.sql.session.timeZone=UTC` |
| `truncate[W]` (numbers) | `col >= v AND col < v + W` |
| `truncate[W]` (strings) | `col LIKE 'v%'`, or `col = 'v'` when `v` is shorter than `W` |
| `bucket[N]` | *not expressible*: Iceberg's `where` parser rejects `system.bucket()` (verified through 1.10). The field doesn't narrow the predicate, and partitions that collapse to the same predicate share one statement. |
| `void` | no predicate |

### Just the predicates

```python
plan.where_clauses()   # one per recommended partition
```

### As data

```python
plan.to_dict(); plan.to_json()
[r.to_dict() for r in rank_partitions(table)]
```

## Orchestration sketch (Airflow)

```python
@task
def plan(table_name: str) -> list[str]:
    table = load_catalog("prod").load_table(table_name)
    return plan_compaction(table, "balanced", max_rewrite_bytes=500 * GB) \
        .to_spark_sql(catalog="prod")

@task
def compact(statements: list[str]) -> None:
    spark = SparkSession.builder.getOrCreate()
    for stmt in statements:
        spark.sql(stmt).collect()
```

Plan where it's cheap (pyiceberg on a small worker); execute where it's powerful (Spark).
