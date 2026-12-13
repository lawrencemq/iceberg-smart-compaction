# Cost model

The cost model is deliberately simple: a few lines of arithmetic you can check by hand.
All costs are in **byte-equivalents**: scanning one byte costs 1.

## Scan cost

The cost of one full scan of a partition:

```
scan_cost = data_bytes
          + data_files   × file_open_cost
          + delete_bytes × (1 + delete_apply_factor)
          + delete_files × file_open_cost
```

`file_open_cost` (default **4 MiB**) is the fixed overhead of touching a file: an
object-store GET with its latency, reading the Parquet footer, the planning metadata, and
task scheduling. 4 MiB is Spark's own estimate (`spark.sql.files.openCostInBytes`). It is
roughly what a core can read in the time it takes to open a file on S3/GCS/ADLS.

## Compaction cost

```
compaction_cost = rewrite_bytes × rewrite_cost_factor          (default 2: read + write)
                + rewritten_files × file_open_cost
                [+ delete_bytes × (1 + delete_apply_factor) + delete_files × file_open_cost
                   when the rewrite applies deletes]
```

## What a rewrite does

| situation | rewrite | files after |
|---|---|---|
| small files only (default) | bin-pack the files `< min_file_size` | `large + healthy + ceil(small_bytes / target)` |
| `DELETE_FILES` triggered | rewrite every data file, apply all deletes | `ceil(data_bytes / target)`; delete files → 0 |
| `LARGE_FILES` triggered | also split files `> max_file_size` | `+ ceil(large_bytes / target) − large_files` |

This mirrors Iceberg's `rewrite_data_files` bin-pack strategy.

## Break-even

```
benefit_per_scan = scan_cost_before − scan_cost_after
break_even_scans = compaction_cost / benefit_per_scan
score            = benefit_per_scan / compaction_cost
```

### Worked examples (defaults)

| partition | before | after | benefit / scan | cost | break-even |
|---|---|---|---|---|---|
| 1,000 × 1 MiB | 1,000 + 4,000 = 5,000 MiB | 1,000 + 16 = 1,016 | 3,984 | 2,000 + 4,000 = 6,000 | **1.5 scans** |
| 2,000 × 6 MiB (streaming) | 12,000 + 8,000 | 12,000 + 188 | 7,812 | 24,000 + 8,000 | **4.1 scans** |
| 10 × 100 MiB | 1,000 + 40 | 1,000 + 16 | 24 | 2,000 + 40 | **85 scans** |
| 4 × 20 MiB (trickle) | 80 + 16 | 80 + 4 | 12 | 160 + 16 | **14.7 scans** |

The third row is "technically small files" that aren't worth rewriting unless the
partition is read constantly. Only high temperatures accept it.

The model has a floor: packing files of mean size *m* can't break even faster than
`1 + 2m / file_open_cost` scans. That's why the frugal threshold is 6 scans, not 1.

## Why full scans?

"Scans" is a unit, not a prediction. Real workloads read partitions partially, at
different rates, with column pruning. If you know a partition is hot (read 500 times a
day) or cold (archived), tighten or loosen `max_break_even_scans` per table, or use
`rank_partitions` and weigh `benefit_per_scan` by your own access statistics:

```python
reads = {"2024-06-01": 900, "2024-06-02": 40}     # from your query logs
impacts = rank_partitions(table)
roi = sorted(impacts, key=lambda i: -reads.get(i.partition.as_dict()["day"], 0)
             * i.benefit_per_scan / max(i.compaction_cost, 1))
```

## Tuning

| knob | raise it when… |
|---|---|
| `file_open_cost` | per-file overhead is high: high-latency object store, many columns, heavy planning |
| `rewrite_cost_factor` | compaction runs on more expensive compute than queries do |
| `delete_apply_factor` | equality deletes dominate (they are costlier to apply than position deletes) |

## What it ignores

- **Data clustering / sort order.** Compaction with `sort` or `z-order` strategies can make
  file pruning better. That benefit isn't modelled, so the advisor is conservative for
  them.
- **Metadata size.** Fewer files also means smaller manifests and faster planning for the
  whole table. That isn't counted per partition, which again makes the model
  conservative.
- **Access frequency.** See *Why full scans?* above.
