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
- The documentation site is built with MkDocs Material from `docs/`, plus the README (as
  the home page) and CHANGELOG. To preview it:

  ```bash
  pip install -e ".[docs]"
  mkdocs serve
  ```

  CI runs `mkdocs build --strict` on every PR, and merging to `main` publishes the site
  to GitHub Pages. Page titles and search descriptions live in `scripts/mkdocs_hooks.py`.
- The test suite guards some properties (monotonic in temperature, healthy partitions
  never chosen, streaming partitions always chosen). Keep them green.
- Set `ISC_ICEBERG_SPARK_PACKAGE` to test another Iceberg runtime version.

## Releasing

Releases are published to PyPI automatically when a version tag is pushed.

1. Bump `__version__` in `src/iceberg_smart_compaction/__about__.py` and add a
   `CHANGELOG.md` entry, then merge to `main`.
2. Tag the merged commit and push the tag:

   ```bash
   git checkout main && git pull
   ```

   ```bash
   git tag v0.2.0 && git push origin v0.2.0
   ```

The `publish` workflow then:

- fails unless the tag (minus the `v`) equals `__version__` (`scripts/check_version.py`);
- fails unless the tagged commit is on `main`;
- runs the tests, builds, runs `twine check`, and confirms the wheel and sdist carry the same version;
- uploads to PyPI with trusted publishing (environment `pypi`);
- creates a GitHub release with generated notes and the built files attached. If you
  already created the release by hand (to write your own notes), it keeps your notes
  and just attaches the files.

If a check fails, nothing is uploaded. Delete the tag (`git push --delete origin v0.2.0`), fix
it, and tag again. PyPI never accepts the same version twice, so a version that did
upload needs a new number.

One-time setup: on PyPI, add a trusted publisher for this repository with workflow
`publish.yml` and environment `pypi`; on GitHub, create an environment named `pypi`.
