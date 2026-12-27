# iceberg-smart-compaction

**Compact the Iceberg partitions that pay for themselves, and leave the rest alone.**

[![CI](https://github.com/lawrencemq/iceberg-smart-compaction/actions/workflows/ci.yml/badge.svg)](https://github.com/lawrencemq/iceberg-smart-compaction/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/iceberg-smart-compaction.svg)](https://pypi.org/project/iceberg-smart-compaction/)
[![Python](https://img.shields.io/pypi/pyversions/iceberg-smart-compaction.svg)](https://pypi.org/project/iceberg-smart-compaction/)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/LICENSE)

`iceberg-smart-compaction` reads an Apache Iceberg table's **metadata only** (never the data
files) and tells you which partitions are worth compacting. It uses
[pyiceberg](https://py.iceberg.apache.org/) or PySpark to read that metadata. It weighs
what each rewrite will **cost** in compute against what it will **save** at query time.
Then it returns the short list where the trade is good, best first.

One knob, **`temperature`**, slides it from *frugal* (only obvious, fast-payback wins)
to *eager* (anything measurably fragmented).

<p align="center">
  <img src="https://raw.githubusercontent.com/lawrencemq/iceberg-smart-compaction/main/docs/images/tradeoff.png" width="640"
       alt="Benefit captured vs. compute spent: smart compaction curve above the proportional diagonal">
</p>

On the [synthetic benchmark table](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/measuring.md) (300 partitions, 27,629 data files),
the frugal setting captures **66 % of the achievable scan-cost savings for 36 % of the
compute** of compacting everything. Balanced captures **98 % for 77 %**.

---

## Contents

- [Why](#why)
- [Installation](#installation)
- [Quickstart](#quickstart)
- [Temperature](#temperature)
- [Ranking partitions by impact](#ranking-partitions-by-impact)
- [Running the compaction](#running-the-compaction)
- [Command line](#command-line)
- [Measuring and charts](#measuring-and-charts)
- [Documentation](#documentation)
- [Development](#development)

## Why

Iceberg tables fed by streaming, micro-batches, late data or merge-on-read upserts
build up **small files** and **delete files**. Every one adds per-file overhead to every
query: an object-store request, a footer read, planning metadata, delete application.
The usual fix is a scheduled `rewrite_data_files` over the whole table. That spends
compute rewriting partitions that were fine, or barely bad, or will never be read again.

This library decides partition by partition:

- **Obvious cases.** Lots of small files (under half the table's target size, 128 MiB by default) making up most of the partition, or a pile
  of delete files.
- **Statistical cases.** A partition far more fragmented than its siblings (robust
  z-score), even if absolute counts look modest.
- **The cost gate.** Every candidate must repay its rewrite within *N* full scans of the
  partition, by a simple, explainable [cost model](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/cost-model.md).
- **Some imperfection is fine.** A healthy partition with a handful of small files is left
  alone.

## Installation

```bash
pip install "iceberg-smart-compaction[pyiceberg]"   # read tables with pyiceberg
```

```bash
pip install "iceberg-smart-compaction[spark]"       # read tables with PySpark
```

```bash
pip install "iceberg-smart-compaction[viz]"         # charts (matplotlib)
```

```bash
pip install "iceberg-smart-compaction[all]"         # everything
```

The decision engine itself has **no dependencies**. Python 3.10+.

## Quickstart

### With pyiceberg

```python
from pyiceberg.catalog import load_catalog
from iceberg_smart_compaction import plan_compaction

table = load_catalog("prod").load_table("analytics.events")

plan = plan_compaction(table, temperature="balanced")

print(plan)
# CompactionPlan(table='analytics.events', temperature=0.50, recommended=109/300,
#                rewrite=234.66 GiB, files 24284→1658)

for rec in plan:                       # best first
    print(rec.partition, [r.value for r in rec.reasons],
          f"{rec.files_before}→{rec.files_after} files",
          f"pays back in {rec.break_even_scans:.1f} scans")
# day=2024-06-01  ['small_files', 'fragmentation_outlier']  475→11 files  pays back in 4.0 scans
# ...

plan.partitions        # [{'day': '2024-06-01'}, ...]  ← plain dicts
```

### With Spark

```python
from iceberg_smart_compaction import plan_compaction

plan = plan_compaction("prod.analytics.events", temperature=0.3, spark=spark)

for stmt in plan.to_spark_sql():
    spark.sql(stmt)    # CALL prod.system.rewrite_data_files(table => ..., where => ...)
```

With Spark, the aggregation runs inside Spark against the `files` metadata table, so only
one row per partition reaches the driver.

### With your own metadata

```python
from iceberg_smart_compaction import FileInfo, PartitionKey, plan_compaction

files = [FileInfo(PartitionKey.of({"day": "2024-06-01"}), size_bytes) for size_bytes in sizes]
plan = plan_compaction(files)
```

## Temperature

| temperature | preset         | behaviour                                                          |
|-------------|----------------|--------------------------------------------------------------------|
| `0.0`       | `frugal`       | Only the obvious: ≥ 32 small files, ≥ 75 % of the partition, repays in ≤ 6 scans. |
| `0.25`      | `conservative` | Adds clearly fragmented partitions and heavier delete buildup.     |
| `0.5`       | `balanced`     | **Default.** Statistical outliers, moderate delete buildup, ≤ ~39 scans payback. |
| `0.75`      | `aggressive`   | Most fragmentation, including files just under the healthy size.  |
| `1.0`       | `eager`        | Anything with ≥ 2 small files that shows any benefit (≤ 250 scans). |

Every threshold behind the knob can be pinned on its own:

```python
from iceberg_smart_compaction import CompactionConfig, MB, GB, plan_compaction

config = CompactionConfig(
    temperature=0.4,
    target_file_size=512 * MB,      # default: the table's write.target-file-size-bytes
    min_file_size=256 * MB,         # below this is "small" (default: half the target)
    max_file_size=1024 * MB,        # above this is "large" (default: twice the target)
    max_break_even_scans=20,        # pin the cost gate regardless of temperature
    max_rewrite_bytes=500 * GB,     # budget: best-scoring partitions first
)
plan = plan_compaction(table, config=config)
```

File sizes follow each table's `write.target-file-size-bytes` unless you set them; pass
`use_table_properties=False` to always use the 256 MiB default. See [docs/configuration.md](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/configuration.md) for every option and the exact
temperature curves.

<p align="center">
  <img src="https://raw.githubusercontent.com/lawrencemq/iceberg-smart-compaction/main/docs/images/temperature_sweep.png" width="720"
       alt="Partitions compacted, data rewritten, scan cost removed and break-even scans versus temperature">
</p>

## Ranking partitions by impact

`plan_compaction` answers *"what should I compact?"*. `rank_partitions` answers
*"how much would compacting each partition matter?"*. It covers **every** partition,
including the ones the plan skipped, so you can build your own policy, dashboards or alerts.

```python
from iceberg_smart_compaction import rank_partitions

for p in rank_partitions(table)[:5]:
    print(p.partition, p.priority.value, f"{p.importance:.1%}",
          f"files {p.files_before}→{p.files_after} (-{p.file_count_reduction:.0%})",
          f"mean size {p.mean_file_size_before / 2**20:.0f}→{p.mean_file_size_after / 2**20:.0f} MiB",
          f"scan cost -{p.scan_cost_reduction:.0%}")
# day=2024-06-01  high  10.9%  files 2803→66 (-98%)  mean size 6→254 MiB  scan cost -39%
```

| field | meaning |
|---|---|
| `importance` | This partition's share (0–1) of all achievable scan-cost savings in the table. Sums to 1. |
| `priority` | `critical` / `high` / `medium` / `low` / `none`, from the size of the improvement and how fast it pays back. |
| `files_before` → `files_after` | Predicted data-file count. |
| `mean_file_size_before` → `_after` | Predicted mean data-file size, in bytes. |
| `scan_cost_reduction` | Fraction of this partition's scan cost removed. |
| `break_even_scans` | Full scans until the rewrite has paid for itself. |
| `recommended`, `reasons`, `skipped_because` | What `plan_compaction` decided at the given temperature, and why. |

<p align="center">
  <img src="https://raw.githubusercontent.com/lawrencemq/iceberg-smart-compaction/main/docs/images/importance.png" width="640" alt="Top partitions by share of achievable savings">
</p>

## Running the compaction

The library **recommends**; your engine **executes**. The plan gives you:

```python
plan.where_clauses()
# ["region = 'us' AND (ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00')", ...]

plan.to_spark_sql(catalog="prod", options={"partial-progress.enabled": "true"})
# ["CALL prod.system.rewrite_data_files(table => 'analytics.events', where => '...', options => map(...))", ...]

plan.to_json()   # for Airflow, Dagster, a ticket, a Slack bot...
```

Partition transforms (`day`, `month`, `year`, `hour`, `truncate`) are translated back into
predicates on the source column. For time ranges, run with `spark.sql.session.timeZone=UTC`.
Iceberg can't filter `rewrite_data_files` by bucket, so bucket fields widen the predicate.
See [docs/integrations.md](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/integrations.md).

## Command line

```bash
iceberg-smart-compaction plan --catalog prod --table analytics.events -t balanced
```

```bash
iceberg-smart-compaction plan --catalog prod --table analytics.events -t 0.3 --format sql --max-rewrite-gb 500
```

```bash
iceberg-smart-compaction rank --catalog prod --table analytics.events --top 20
```

```bash
iceberg-smart-compaction demo --out ./charts      # synthetic table + all the charts
```

`--catalog` is a [pyiceberg catalog](https://py.iceberg.apache.org/configuration/) name
(`~/.pyiceberg.yaml` or `PYICEBERG_CATALOG__*` env vars). Output formats: `table`, `json`,
`sql`, `where`.

## Measuring and charts

The library ships with what you need to see what a temperature does before you trust it:

```python
from iceberg_smart_compaction import plan_compaction, load_partition_stats
from iceberg_smart_compaction.evaluate import sweep, evaluate_baseline
from iceberg_smart_compaction.viz import plot_tradeoff, plot_partition_map

stats, config, *_ = load_partition_stats(table)
evals = sweep(stats)                              # temperatures 0.0, 0.1 … 1.0
for e in evals:
    print(e.temperature, f"{e.benefit_captured:.0%} of benefit for {e.relative_cost:.0%} of cost")

plot_tradeoff(evals, evaluate_baseline(stats)).savefig("tradeoff.png")
plot_partition_map(plan_compaction(stats)).savefig("partitions.png")
```

<p align="center">
  <img src="https://raw.githubusercontent.com/lawrencemq/iceberg-smart-compaction/main/docs/images/partition_map.png" width="640" alt="Each partition by file count and mean file size, coloured by decision">
</p>

There is also a seeded synthetic-table generator
(`iceberg_smart_compaction.simulate`) with realistic partition archetypes: streaming
sinks, trickles, late-data piles, near-target files, CDC deletes, oversized files. Use it
to benchmark settings and to test your own policies. See
[docs/measuring.md](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/measuring.md).

## Documentation

| | |
|---|---|
| [How it decides](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/how-it-works.md) | Triggers, the outlier statistics, the cost gate, budgets |
| [Cost model](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/cost-model.md) | The formulas, the assumptions, and when to change them |
| [Configuration](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/configuration.md) | Every option and the temperature curves |
| [Integrations](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/integrations.md) | pyiceberg, Spark, generated SQL, schedulers |
| [Measuring & charts](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/measuring.md) | Evaluation, sweeps, the simulator, every chart |
| [API reference](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/docs/api.md) | Public functions and classes |

## Development

```bash
git clone https://github.com/lawrencemq/iceberg-smart-compaction && cd iceberg-smart-compaction
```

```bash
pip install -e ".[dev]"
```

```bash
pytest                    # unit + pyiceberg integration tests
```

```bash
pip install pyspark && pytest -m spark   # local Spark + Iceberg (needs Java)
```

```bash
ruff check . && mypy
```

```bash
python scripts/generate_docs_images.py   # regenerate the README charts
```

See [CONTRIBUTING.md](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/CONTRIBUTING.md). Licensed under [Apache 2.0](https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/LICENSE).
