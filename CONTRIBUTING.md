# Contributing

```bash
pip install -e ".[dev]"
```

```bash
pytest                       # fast: unit + pyiceberg integration (SQLite catalog)
```

```bash
pytest -m spark              # needs pyspark + Java; downloads the Iceberg Spark runtime
```

```bash
ruff check . && mypy
```

- The decision engine (`models`, `config`, `cost`, `advisor`, `ranking`) must stay
  dependency-free. Optional engines live in `sources/`, charts in `viz.py`.
- Behaviour changes to thresholds or the cost model should update
  `docs/configuration.md` / `docs/cost-model.md` and regenerate the charts
  (`python scripts/generate_docs_images.py`).
- The test suite guards some properties (monotonic in temperature, healthy partitions
  never chosen, streaming partitions always chosen). Keep them green.
- Set `ISC_ICEBERG_SPARK_PACKAGE` to test another Iceberg runtime version.

## Releasing

1. Bump `src/iceberg_smart_compaction/__about__.py` and `CHANGELOG.md`.
2. Tag `vX.Y.Z` and publish a GitHub release. The `publish` workflow builds and uploads to
   PyPI with trusted publishing. Configure the PyPI project's trusted publisher as
   this repository, workflow `publish.yml`, environment `pypi`.
