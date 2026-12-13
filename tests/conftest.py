from __future__ import annotations

import pytest

from iceberg_smart_compaction import (
    MB,
    CompactionConfig,
    FileContent,
    FileInfo,
    PartitionKey,
    PartitionStats,
    aggregate_files,
)


def key(value: object = "p", field: str = "day", spec_id: int = 0) -> PartitionKey:
    return PartitionKey(((field, value),), spec_id)


def files(k: PartitionKey, sizes_mb: list[float],
          content: FileContent = FileContent.DATA) -> list[FileInfo]:
    return [FileInfo(k, int(s * MB), record_count=int(s * 1000), content=content)
            for s in sizes_mb]


def stats(k: PartitionKey | str = "p", sizes_mb: list[float] | None = None,
          deletes_mb: list[float] | None = None,
          config: CompactionConfig | None = None) -> PartitionStats:
    config = config or CompactionConfig()
    k = key(k) if isinstance(k, str) else k
    fs = files(k, sizes_mb or [])
    fs += files(k, deletes_mb or [], FileContent.POSITION_DELETES)
    agg = aggregate_files(fs, config.min_file_size, config.max_file_size)
    return agg[0] if agg else PartitionStats(partition=k)


def healthy_sizes(n: int = 10) -> list[float]:
    return [256.0] * n


@pytest.fixture
def config() -> CompactionConfig:
    return CompactionConfig()


@pytest.fixture
def synthetic_stats(config: CompactionConfig) -> list[PartitionStats]:
    from iceberg_smart_compaction.simulate import generate_table

    return aggregate_files(generate_table(seed=7), config.min_file_size, config.max_file_size)


# ---------------------------------------------------------------- pyiceberg
def _catalog(tmp_path):
    pytest.importorskip("pyiceberg")
    pytest.importorskip("sqlalchemy")
    from pyiceberg.catalog.sql import SqlCatalog

    cat = SqlCatalog("test", uri=f"sqlite:///{tmp_path}/catalog.db",
                     warehouse=f"file://{tmp_path}/warehouse")
    cat.create_namespace("db")
    return cat


def _arrow_schema():
    import pyarrow as pa

    return pa.schema([("region", pa.string()), ("ts", pa.timestamp("us")),
                      ("value", pa.int64())])


def _batch(region: str, day: int, n: int = 10):
    import datetime as dt

    import pyarrow as pa

    ts = dt.datetime(2024, 1, day, 12)
    return pa.table({"region": [region] * n, "ts": [ts] * n, "value": list(range(n))},
                    schema=_arrow_schema())


@pytest.fixture
def pyiceberg_catalog(tmp_path):
    return _catalog(tmp_path)


@pytest.fixture
def pyiceberg_table(pyiceberg_catalog):
    """region (identity) × ts_day (day) partitioned; us/day1 gets many tiny appends."""
    pytest.importorskip("pyiceberg_core")
    from pyiceberg.transforms import DayTransform

    table = pyiceberg_catalog.create_table("db.events", schema=_arrow_schema())
    with table.update_spec() as spec:
        spec.add_identity("region")
        spec.add_field("ts", DayTransform(), "ts_day")
    for _ in range(12):
        table.append(_batch("us", 1))
    for _ in range(3):
        table.append(_batch("eu", 2))
    table.append(_batch("eu", 3))
    return table
