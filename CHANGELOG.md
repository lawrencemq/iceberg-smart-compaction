# Changelog

## Unreleased

- Documentation site at https://lawrencemq.github.io/iceberg-smart-compaction/, built with
  MkDocs Material and published from `main` by GitHub Actions. The package's
  Documentation link now points there.

## 0.2.1

- Python 3.14 and 3.15 are now tested in CI and listed as supported. No code changes were
  needed. The Spark integration is still tested on Python 3.12 only.

## 0.2.0

- README images and links are relative again, so they render on GitHub while the repo is
  private. The PyPI copy of the README is rewritten to absolute URLs at build time
  (`hatch-fancy-pypi-readme`).
- File sizes now follow each table's `write.target-file-size-bytes` (pyiceberg and Spark).
  Unset minimum and maximum default to half and twice the target. Explicit sizes still win;
  `use_table_properties=False` / `--ignore-table-properties` turns it off.
- `plan.config` and `plan.summary()` report the sizes used and where they came from
  (`config`, `table` or `default`). The `plan` CLI prints them.
- Generated `rewrite_data_files` SQL passes the plan's file sizes and `min_input_files` as
  options, so Iceberg rewrites what the plan assumed (`include_size_options=False` to omit).
- **Breaking:** file sizes must now satisfy `min < target < max` strictly, as Iceberg requires.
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
