# Changelog

## Unreleased

- The publish workflow no longer fails when the GitHub release already exists; it
  attaches the built files to it instead.

## 0.1.1

- README images and documentation links now use absolute GitHub URLs, so they render on
  the PyPI project page.

## 0.1.0

First release.

- `plan_compaction`: per-partition compaction recommendations from Iceberg metadata, via
  pyiceberg, Spark, or your own file listings.
- `rank_partitions`: every partition with its expected impact (importance, priority,
  file count and mean size before/after, scan-cost reduction, break-even).
- `temperature` knob (0 = frugal … 1 = eager) with presets, and explicit overrides for every threshold.
- Triggers: small files, statistical fragmentation outliers, delete files, opt-in large-file splitting.
- Explainable cost model with a break-even gate, and budgets (`max_partitions`, `max_rewrite_bytes`).
- Spark SQL generation (`rewrite_data_files`) with partition-transform translation.
- Evaluation, temperature sweeps, a synthetic table simulator and matplotlib charts.
- CLI: `iceberg-smart-compaction plan | rank | demo`.
- Publishing is triggered by pushing a `vX.Y.Z` tag. The workflow checks the tag against `__version__` and the built files, then creates the GitHub release.
