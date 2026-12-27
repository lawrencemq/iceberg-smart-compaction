# How it decides

`plan_compaction` runs three stages over per-partition statistics:

```
files metadata ──► per-partition stats ──► triggers ──► cost gate ──► budget ──► plan
```

## 1. Per-partition statistics

From Iceberg's `files` metadata table (`table.inspect.files()` in pyiceberg,
`<table>.files` in Spark), each partition is reduced to counts and sums:

| statistic | meaning |
|---|---|
| `data_file_count`, `data_bytes` | data files and their total size |
| `small_file_count`, `small_file_bytes` | data files `< min_file_size` (half the target: 128 MiB unless the table or you say otherwise) |
| `large_file_count`, `large_file_bytes` | data files `> max_file_size` (twice the target: 512 MiB by default) |
| `position_delete_file_count`, `equality_delete_file_count`, `delete_bytes` | merge-on-read delete files |
| `data_bytes_sq` | sum of squared sizes (for standard deviation) |

Everything is a count or a sum, so the aggregation can run in Spark (or pyarrow) and
never needs individual file rows on the driver. Partitions written under different
partition specs (after partition evolution) are kept apart by `spec_id`.

From these the advisor derives:

- **ideal file count** = `ceil(data_bytes / target_file_size)`: the number of files a perfectly
  packed partition would have.
- **fragmentation** = `data_file_count / ideal file count`. `1.0` is perfect; a partition of
  1,000 × 1 MiB files has fragmentation 250.
- **small-file ratio** = `small_file_count / data_file_count`.

## 2. Triggers: is there a reason to look?

A partition needs at least one trigger. All thresholds come from `temperature`
(see [configuration](configuration.md)).

### `SMALL_FILES`: the obvious case

```
small_file_count ≥ min_small_files   AND   small_file_ratio ≥ min_small_file_ratio
```

Both parts matter. Thirty small files in a partition of 2,000 healthy files is normal
churn (ratio 1.5 %). Thirty small files making up the whole partition is a compaction
target. This is how "it's okay if some files are under best practice" is expressed.

### `FRAGMENTATION_OUTLIER`: the statistical case

The advisor computes `log(fragmentation)` for every partition with data and turns it
into a **robust z-score**:

```
z = (x − median) / (1.4826 × MAD)
```

The median and MAD (median absolute deviation) are used instead of mean and standard
deviation because the outliers would otherwise inflate the very spread they're measured
against. If more than half the partitions are identical (MAD = 0, which is common when
most partitions are perfectly compacted), it falls back to the mean absolute deviation.
The log makes ratios comparable: 2× and 200× fragmentation are spaced by orders of
magnitude, not linearly.

```
z ≥ outlier_zscore   AND   small_file_count ≥ min_input_files
```

This catches "this partition is much worse than its neighbours" even when its absolute
small-file count sits under `min_small_files`. Fewer than 3 partitions means no
population to compare against, so z = 0.

### `DELETE_FILES`: merge-on-read pressure

```
delete_file_count ≥ min_delete_files   OR   delete_bytes / data_bytes ≥ min_delete_ratio
```

Every read must open and apply every delete file. Clearing them requires rewriting the
partition's data files (a *full rewrite*), which the cost model prices accordingly.

### `LARGE_FILES`: opt-in policy

Only with `split_large_files=True`. Splitting oversized files doesn't reduce file count,
so the scan cost model sees no benefit. It's treated as an explicit policy and skips the
cost gate.

## 3. The cost gate: is it worth it?

For each triggered partition the [cost model](cost-model.md) estimates:

- the **compaction cost** (bytes rewritten × 2 for read+write, plus per-file overhead);
- the **benefit per scan** (the reduction in per-file overhead and delete application on
  every full read of the partition).

Their ratio, **break-even scans**, is how many full scans of the partition it takes for the
rewrite to pay for itself. The partition passes if:

```
break_even_scans ≤ max_break_even_scans        (6 at t=0 … ~39 at t=0.5 … 250 at t=1)
```

Two more guards apply:

- at least `min_input_files` (default 2) files must be rewritten, since merging one file
  achieves nothing;
- if a full rewrite (to clear deletes) fails the gate but packing the small files alone
  would pass, the advisor falls back to the cheaper rewrite and drops the delete reason.

## 4. Score, order and budget

Each recommendation has a `score` = benefit ÷ cost (the inverse of break-even). The plan
is sorted by score, best first. With `max_partitions` and/or `max_rewrite_bytes`, a
greedy pass keeps the best-scoring partitions that fit. A partition too big for the
remaining byte budget is skipped, and smaller ones after it can still fit. Skipped
partitions are marked `skipped_because="over budget"`.

## Explaining a decision

Every partition, chosen or not, is in `plan.evaluated` with its reasons, z-score,
estimates and `skipped_because`:

```python
for r in plan.evaluated:
    if not r.recommended and r.reasons:
        print(r.partition, r.reasons, r.skipped_because)
# day=2024-03-02 [<Reason.SMALL_FILES>] break-even 61.3 scans exceeds 38.7
```

## Properties the test suite guarantees

- **Monotonic in temperature.** Raising the temperature never drops a partition a lower
  temperature chose (without a budget).
- **Healthy partitions are never chosen**, at any temperature.
- **A single file is never rewritten on its own.**
- **Streaming-sink partitions** (thousands of tiny files) are chosen at every temperature,
  including `0.0`.
