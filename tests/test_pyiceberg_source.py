import datetime as dt

import pytest

pytest.importorskip("pyiceberg")
pa = pytest.importorskip("pyarrow")

from conftest import _arrow_schema, _batch  # noqa: E402

from iceberg_smart_compaction import (  # noqa: E402
    MB,
    CompactionConfig,
    PartitionField,
    plan_compaction,
    rank_partitions,
)
from iceberg_smart_compaction.sources.pyiceberg import (  # noqa: E402
    is_pyiceberg_table,
    partition_fields,
    partition_stats_from_arrow,
    partition_stats_from_pyiceberg,
)

pytestmark = pytest.mark.integration


def test_is_pyiceberg_table(pyiceberg_table):
    assert is_pyiceberg_table(pyiceberg_table)
    assert not is_pyiceberg_table(object())


def test_stats_from_real_table(pyiceberg_table):
    st = {str(s.partition): s for s in partition_stats_from_pyiceberg(pyiceberg_table)}
    assert set(st) == {"region=us/ts_day=2024-01-01", "region=eu/ts_day=2024-01-02",
                       "region=eu/ts_day=2024-01-03"}
    us = st["region=us/ts_day=2024-01-01"]
    assert us.data_file_count == 12
    assert us.small_file_count == 12  # every file is a few KiB
    assert us.record_count == 120
    assert us.partition.as_dict()["ts_day"] == dt.date(2024, 1, 1)


def test_partition_fields(pyiceberg_table):
    fields = partition_fields(pyiceberg_table)
    spec_id = pyiceberg_table.spec().spec_id
    assert fields[spec_id] == [PartitionField("region", "region", "identity"),
                               PartitionField("ts_day", "ts", "day")]


def test_plan_end_to_end(pyiceberg_table):
    plan = plan_compaction(pyiceberg_table, temperature="eager")
    assert plan.table_name == "db.events"
    assert str(plan[0].partition) == "region=us/ts_day=2024-01-01"
    # the single-file partition is never chosen
    assert "region=eu/ts_day=2024-01-03" not in {str(k) for k in plan.partition_keys}
    where = plan.where_clauses()[0]
    assert where == ("region = 'us' AND (ts >= TIMESTAMP '2024-01-01 00:00:00' "
                     "AND ts < TIMESTAMP '2024-01-02 00:00:00')")
    sql = plan.to_spark_sql(catalog="prod")
    assert sql[0].startswith("CALL prod.system.rewrite_data_files(table => 'db.events'")


def test_frugal_skips_tiny_table(pyiceberg_table):
    # 12 files is below the frugal small-file count and there are too few partitions
    # for an outlier verdict.
    assert len(plan_compaction(pyiceberg_table, temperature="frugal")) == 0


def test_rank_end_to_end(pyiceberg_table):
    impacts = rank_partitions(pyiceberg_table)
    assert str(impacts[0].partition) == "region=us/ts_day=2024-01-01"
    assert impacts[0].files_after == 1
    assert sum(i.importance for i in impacts) == pytest.approx(1)


def test_snapshot_id(pyiceberg_table):
    first = pyiceberg_table.history()[0].snapshot_id  # after the first append
    st = partition_stats_from_pyiceberg(pyiceberg_table, snapshot_id=first)
    assert len(st) == 1 and st[0].data_file_count == 1


def test_empty_table(pyiceberg_catalog):
    t = pyiceberg_catalog.create_table("db.empty", schema=_arrow_schema())
    assert partition_stats_from_pyiceberg(t) == []
    assert len(plan_compaction(t)) == 0


def test_unpartitioned_table(pyiceberg_catalog):
    t = pyiceberg_catalog.create_table("db.flat", schema=_arrow_schema())
    for _ in range(5):
        t.append(_batch("us", 1))
    (s,) = partition_stats_from_pyiceberg(t)
    assert s.partition.is_unpartitioned
    assert s.data_file_count == 5
    plan = plan_compaction(t, temperature=1.0)
    assert plan.where_clauses() == [""]


def test_spec_evolution(pyiceberg_catalog):
    pytest.importorskip("pyiceberg_core")
    t = pyiceberg_catalog.create_table("db.evolve", schema=_arrow_schema())
    with t.update_spec() as spec:
        spec.add_identity("region")
    for _ in range(3):
        t.append(_batch("us", 1))
    from pyiceberg.transforms import DayTransform

    with t.update_spec() as spec:
        spec.add_field("ts", DayTransform(), "ts_day")
    for _ in range(3):
        t.append(_batch("us", 1))
    st = partition_stats_from_pyiceberg(t)
    assert len({s.partition.spec_id for s in st}) == 2
    assert all(s.data_file_count == 3 for s in st)


def test_arrow_aggregation_matches_python(config):
    from conftest import files, key, stats

    from iceberg_smart_compaction import FileContent

    fs = files(key("a"), [1, 2, 300, 700]) + files(key("a"), [1], FileContent.EQUALITY_DELETES)
    fs += files(key("b"), [5]) + files(key("b"), [1], FileContent.POSITION_DELETES)
    arrow = pa.table({
        "content": pa.array([int(f.content) for f in fs], pa.int8()),
        "spec_id": pa.array([0] * len(fs), pa.int32()),
        "partition": pa.array([{"day": f.partition.values[0][1]} for f in fs]),
        "file_size_in_bytes": [f.file_size_in_bytes for f in fs],
        "record_count": [f.record_count for f in fs],
    })
    got = partition_stats_from_arrow(arrow, config)
    expected = [stats("a", [1, 2, 300, 700]), stats("b", [5], deletes_mb=[1])]
    expected[0].equality_delete_file_count = 1
    expected[0].delete_bytes = 1 * MB
    expected[0].delete_record_count = 1000
    for g, e in zip(got, expected, strict=True):
        assert g.to_dict() == e.to_dict()
        assert g.delete_bytes == e.delete_bytes


def test_arrow_without_partition_column(config):
    arrow = pa.table({"content": pa.array([0, 0], pa.int8()), "spec_id": [0, 0],
                      "file_size_in_bytes": [1, 2], "record_count": [1, 1]})
    (s,) = partition_stats_from_arrow(arrow, CompactionConfig())
    assert s.partition.is_unpartitioned and s.data_file_count == 2


class TestTableFileSizes:
    @pytest.fixture
    def table(self, pyiceberg_table):
        with pyiceberg_table.transaction() as tx:
            tx.set_properties({"write.target-file-size-bytes": str(64 * MB)})
        return pyiceberg_table

    def test_plan_uses_table_target(self, table):
        plan = plan_compaction(table, temperature="eager")
        assert plan.config.target_file_size == 64 * MB
        assert plan.config.min_file_size == 32 * MB
        assert plan.config.max_file_size == 128 * MB
        assert plan.summary()["file_size_source"] == "table"
        assert f"'target-file-size-bytes', '{64 * MB}'" in plan.to_spark_sql("cat")[0]

    def test_explicit_override_wins(self, table):
        plan = plan_compaction(table, target_file_size=512 * MB)
        assert plan.config.target_file_size == 512 * MB
        assert plan.summary()["file_size_source"] == "config"

    def test_config_object_override_wins(self, table):
        plan = plan_compaction(table, config=CompactionConfig(target_file_size=128 * MB))
        assert plan.config.target_file_size == 128 * MB

    def test_ignore_table_properties(self, table):
        plan = plan_compaction(table, use_table_properties=False)
        assert plan.config.target_file_size == 256 * MB
        assert plan.summary()["file_size_source"] == "default"

    def test_rank_uses_table_target(self, table):
        (top, *_) = rank_partitions(table)
        assert top.files_after == 1

    def test_small_classification_uses_table_sizes(self, pyiceberg_catalog):
        # 2 KiB-ish files; with a tiny table target they stop counting as "small".
        t = pyiceberg_catalog.create_table(
            "db.tiny", schema=_arrow_schema(),
            properties={"write.target-file-size-bytes": "200"})
        for _ in range(3):
            t.append(_batch("us", 1))
        _, cfg, *_ = __import__("iceberg_smart_compaction").load_partition_stats(t)
        assert cfg.target_file_size == 200
        st = partition_stats_from_pyiceberg(t, cfg)
        assert st[0].small_file_count == 0
