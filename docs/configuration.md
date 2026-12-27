# Configuration

Everything lives on one frozen dataclass, `CompactionConfig`. Pass it whole, or pass
keyword overrides straight to `plan_compaction` / `rank_partitions`:

```python
plan_compaction(table, temperature=0.3, target_file_size=512 * MB, min_file_size=256 * MB)
plan_compaction(table, config=CompactionConfig(temperature=0.3, max_partitions=50))
```

## Temperature

`temperature` takes a float in `[0, 1]` or a preset name:

| preset | value |
|---|---|
| `frugal` | 0.0 |
| `conservative` | 0.25 |
| `balanced` (default) | 0.5 |
| `aggressive` | 0.75 |
| `eager` | 1.0 |

It interpolates six thresholds between a *cold* and a *hot* end point. Thresholds that span
orders of magnitude interpolate geometrically, the rest linearly:

| threshold | t = 0 | 0.25 | 0.5 | 0.75 | 1.0 | interpolation |
|---|---|---|---|---|---|---|
| `min_small_files` | 32 | 16 | 8 | 4 | 2 | geometric |
| `min_small_file_ratio` | 0.75 | 0.59 | 0.43 | 0.26 | 0.10 | linear |
| `outlier_zscore` | 5.0 | 4.1 | 3.3 | 2.4 | 1.5 | linear |
| `max_break_even_scans` | 6 | 15 | 39 | 98 | 250 | geometric |
| `min_delete_files` | 32 | 13.5 | 5.7 | 2.4 | 1 | geometric |
| `min_delete_ratio` | 0.20 | 0.095 | 0.045 | 0.021 | 0.01 | geometric |

Setting any of them explicitly **pins** it; the temperature then only moves the others:

```python
CompactionConfig(temperature=0.8, max_break_even_scans=10)   # eager triggers, strict payback
```

`config.resolved()` returns every value with the temperature applied, which is handy for
logging.

## File-size targets

By default the sizes come **from the table**. Anything you set yourself takes precedence.

| option | when you don't set it | meaning |
|---|---|---|
| `target_file_size` | the table's `write.target-file-size-bytes`, else 256 MiB | size compaction writes |
| `min_file_size` | half the target | below this a data file is *small* |
| `max_file_size` | twice the target | above this a data file is *large* |
| `use_table_properties` | `True` | set `False` to ignore the table's property |

So a table with `write.target-file-size-bytes = 536870912` (512 MiB) is judged
against 256 MiB to 1 GiB. A table that doesn't set the property uses the library
default: 256 MiB, within 128 MiB to 512 MiB.

```python
plan_compaction(table)                                  # follow the table
plan_compaction(table, target_file_size=128 * MB)       # override the target (min/max follow)
plan_compaction(table, min_file_size=100 * MB)          # table target, your own minimum
plan_compaction(table, use_table_properties=False)      # ignore the table: 256 MiB defaults
```

```bash
iceberg-smart-compaction plan --catalog prod --table db.events --target-file-size-mb 128
```

```bash
iceberg-smart-compaction plan --catalog prod --table db.events --ignore-table-properties
```

`plan.config` holds the sizes that were used, and `plan.summary()["file_size_source"]` says
where the target came from: `"config"`, `"table"` or `"default"`. The `plan` command
prints them under its table.

The sizes must satisfy `0 < min < target < max`. Iceberg's `rewrite_data_files` rejects
anything else.

> **Note** `dataclasses.replace(config, target_file_size=X)` with the same value the
> config filled in automatically leaves it automatic. Pass sizes to `CompactionConfig(...)`
> or as keyword arguments to `plan_compaction` to make them explicit.

## Cost model

| option | default | see |
|---|---|---|
| `file_open_cost` | 4 MiB | [cost model](cost-model.md) |
| `rewrite_cost_factor` | 2.0 | [cost model](cost-model.md) |
| `delete_apply_factor` | 1.0 | [cost model](cost-model.md) |

## Behaviour and budgets

| option | default | meaning |
|---|---|---|
| `min_input_files` | 2 | never rewrite fewer files than this (Iceberg's own `min-input-files` defaults to 5) |
| `split_large_files` | `False` | also flag oversized files (a policy; it bypasses the cost gate) |
| `max_partitions` | `None` | keep at most N partitions, best score first |
| `max_rewrite_bytes` | `None` | keep the best partitions whose rewrites fit in this many bytes |

## Recipes

**Nightly job with a fixed compute budget**

```python
plan_compaction(table, "balanced", max_rewrite_bytes=2 * 1024 * GB)
```

**Streaming table read by dashboards all day**

```python
plan_compaction(table, "aggressive", target_file_size=128 * MB, min_file_size=64 * MB)
```

**Archive / cold table: only fix the egregious**

```python
plan_compaction(table, "frugal")
```

**CDC table with merge-on-read**

```python
plan_compaction(table, 0.4, min_delete_files=10)   # clear deletes once 10 pile up
```
