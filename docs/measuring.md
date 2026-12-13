# Measuring & charts

Trusting an automated compaction policy means seeing what it does. The library includes
an evaluator, a temperature sweep, a synthetic-table simulator, and charts.

## Evaluating a plan

```python
from iceberg_smart_compaction import load_partition_stats, recommend
from iceberg_smart_compaction.evaluate import evaluate_plan, evaluate_baseline, sweep

stats, config, *_ = load_partition_stats(table)          # or from the simulator
e = evaluate_plan(stats, recommend(stats, config), config)

e.benefit_captured     # share of achievable scan-cost savings this plan captures
e.relative_cost        # compaction compute relative to compacting everything
e.efficiency           # benefit_captured / relative_cost (> 1 beats the naive job)
e.scan_cost_reduction  # share of the whole table's scan cost removed
e.break_even_scans     # full table scans until the plan pays for itself
e.net_savings(30)      # byte-equivalents saved after 30 full scans, net of compaction
e.data_files_before, e.data_files_after, e.rewrite_bytes
```

The reference point (**compact everything**) recommends every partition with anything to
merge: thresholds at their minimum, no cost gate. That's the "nightly `rewrite_data_files`
on the whole table" job. It sets both the maximum achievable benefit and the maximum cost.

## Sweeping temperatures

```python
for e in sweep(stats, [0, 0.25, 0.5, 0.75, 1.0]):
    print(f"t={e.temperature:.2f}  {e.partitions_compacted:4d} partitions  "
          f"{e.benefit_captured:5.0%} of benefit  for {e.relative_cost:5.0%} of compute")
```

On the bundled synthetic table (seed 7):

| temperature | partitions | rewritten | data files | benefit captured | compute vs. naive | break-even |
|---|---|---|---|---|---|---|
| 0.0 frugal | 14 | 101 GiB | 27,629 → 11,519 | 66 % | 36 % | 4.1 scans |
| 0.25 conservative | 59 | 201 GiB | → 5,175 | 95 % | 67 % | 5.3 |
| 0.5 balanced | 109 | 235 GiB | → 5,003 | 98 % | 77 % | 5.9 |
| 0.75 aggressive | 129 | 296 GiB | → 4,864 | 100 % | 93 % | 7.1 |
| 1.0 eager | 142 | 320 GiB | → 4,779 | 100 % | 100 % | 7.5 |
| compact everything | 142 | 320 GiB | → 4,779 | 100 % | 100 % | 7.5 |

The shape is the point: most of the benefit is concentrated in a few partitions, and the
last few percent cost a lot.

## The simulator

```python
from iceberg_smart_compaction.simulate import generate_table, DEFAULT_MIX, ARCHETYPES

files = generate_table({"streaming": 10, "healthy": 200, "cdc": 5}, seed=42)
```

Partition archetypes:

| archetype | shape | what a good policy does |
|---|---|---|
| `healthy` | 4–40 files around 256 MiB | leave alone |
| `streaming` | 200–3,000 files of ~4 MiB | compact, always |
| `mixed` | healthy + 20–400 late small files | compact at most temperatures |
| `cdc` | healthy + 5–120 delete files | compact once deletes accumulate |
| `trickle` | 2–6 files of ~20 MiB | only when relatively warm |
| `near_target` | 5–30 files of ~105 MiB | only when eager |
| `single_small` | one small file | never |
| `oversized` | 2–8 files of ~1.5 GiB | only with `split_large_files` |

Partitions are labelled `<archetype>-<n>`, and `archetype_of(key)` recovers it, so you
can check what was chosen:

```python
from collections import Counter
Counter(archetype_of(r.partition) for r in plan)
```

`simulate_files_after(files, plan, config)` returns the file listing after the plan
runs, for before/after comparisons.

## Charts

`pip install "iceberg-smart-compaction[viz]"`. Every function returns a matplotlib
`Figure`. Pass `note="…"` to stamp a caption (e.g. "Synthetic data") onto the image so it
travels with it.

| function | shows |
|---|---|
| `plot_tradeoff(evals, baseline)` | benefit captured vs. compute spent, one point per temperature |
| `plot_temperature_sweep(evals)` | partitions, GiB rewritten, scan cost removed, break-even vs. temperature |
| `plot_partition_map(plan, config)` | every partition by file count × mean size, coloured by decision |
| `plot_file_size_histogram(before, after, config)` | file-size distribution before and after |
| `plot_payback(evals)` | net savings as the table gets read (up to three plans) |
| `plot_partition_importance(impacts)` | top partitions by share of achievable savings, shaded by priority |

![tradeoff](images/tradeoff.png)
![sweep](images/temperature_sweep.png)
![map](images/partition_map.png)
![file sizes](images/file_sizes.png)
![payback](images/payback.png)
![importance](images/importance.png)

Regenerate them with `python scripts/generate_docs_images.py`, or for a quick look at
any temperature:

```bash
iceberg-smart-compaction demo --out ./charts -t conservative
```

## Measuring on a real table

The cost model predicts; to validate, measure before and after on a copy or a branch:

1. `plan = plan_compaction(table, ...)` and record `plan.to_json()`.
2. Run a representative query set and record runtime and the files/bytes scanned
   (Spark UI, or `EXPLAIN` + scan metrics).
3. Execute `plan.to_spark_sql(...)` and record the compaction job's runtime and compute cost.
4. Rerun the query set.
5. Compare the observed savings per query run with `plan.total_benefit_per_scan`, and the
   compaction cost with `plan.total_compaction_cost`. If they're consistently off, adjust
   `file_open_cost` and `rewrite_cost_factor` (see [cost model](cost-model.md)).
