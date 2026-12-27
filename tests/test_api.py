import pytest
from conftest import files, key, stats

from iceberg_smart_compaction import MB, CompactionConfig, load_partition_stats, plan_compaction


def test_plan_from_stats():
    plan = plan_compaction([stats("a", [1] * 500), stats("b", [256] * 4)])
    assert [str(k) for k in plan.partition_keys] == ["day=a"]


def test_plan_from_files():
    fs = files(key("a"), [1] * 500) + files(key("b"), [256] * 4)
    plan = plan_compaction(fs, temperature="frugal")
    assert plan.temperature == 0.0
    assert len(plan) == 1


def test_temperature_and_overrides():
    plan = plan_compaction([stats("a", [1] * 500)], 0.9, target_file_size=128 * MB,
                           min_file_size=64 * MB)
    assert plan.temperature == 0.9
    assert plan[0].files_after == 4  # 500 MiB / 128 MiB


def test_config_plus_temperature():
    cfg = CompactionConfig(temperature=0.1, max_partitions=1)
    plan = plan_compaction([stats("a", [1] * 500), stats("b", [1] * 400)], "eager", config=cfg)
    assert plan.temperature == 1.0
    assert len(plan) == 1


def test_empty_iterable():
    assert len(plan_compaction([])) == 0


def test_mixed_iterable_rejected():
    with pytest.raises(TypeError, match="only PartitionStats or only FileInfo"):
        plan_compaction([stats("a", [1]), 3])


def test_unknown_type_rejected():
    with pytest.raises(TypeError, match="Don't know"):
        plan_compaction(42)


def test_table_name_requires_spark():
    with pytest.raises(TypeError, match="SparkSession"):
        plan_compaction("cat.db.tbl")


def test_load_partition_stats_returns_config():
    st, cfg, name, cols = load_partition_stats([stats("a", [1])], "aggressive")
    assert cfg.temperature == 0.75
    assert name is None and cols == {}
    assert len(st) == 1


def test_plan_carries_resolved_config():
    plan = plan_compaction([stats("a", [1] * 500)])
    assert plan.config is not None
    s = plan.summary()
    assert s["target_file_size"] == 256 * MB
    assert s["file_size_source"] == "default"


def test_override_equal_to_default_is_explicit():
    _, cfg, *_ = load_partition_stats([], target_file_size=256 * MB)
    assert cfg.file_size_source == "config"
    assert cfg.with_table_properties(
        {"write.target-file-size-bytes": str(512 * MB)}).target_file_size == 256 * MB
