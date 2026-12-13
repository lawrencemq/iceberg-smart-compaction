import datetime as dt
import json
import math

import pytest
from conftest import files, key, stats

from iceberg_smart_compaction import (
    MB,
    CompactionConfig,
    FileContent,
    FileInfo,
    PartitionKey,
    PartitionStats,
    aggregate_files,
    recommend,
)


class TestPartitionKey:
    def test_of_and_as_dict_round_trip(self):
        k = PartitionKey.of({"region": "us", "day": dt.date(2024, 1, 1)}, spec_id=2)
        assert k.as_dict() == {"region": "us", "day": dt.date(2024, 1, 1)}
        assert k.spec_id == 2

    def test_unpartitioned(self):
        k = PartitionKey()
        assert k.is_unpartitioned
        assert str(k) == "<unpartitioned>"
        assert PartitionKey.of(None).is_unpartitioned

    def test_str(self):
        assert str(PartitionKey.of({"a": 1, "b": "x"})) == "a=1/b=x"

    def test_hashable_and_equal(self):
        assert {key("a"), key("a"), key("b")} == {key("a"), key("b")}

    def test_sorting_handles_none_and_mixed_types(self):
        ks = [key(None), key("b"), key(3), key("a", spec_id=1)]
        out = sorted(ks)
        assert out[-1].spec_id == 1
        assert out[0] == key(None)

    def test_ordering_against_other_type(self):
        with pytest.raises(TypeError):
            _ = key("a") < 3


class TestPartitionStats:
    def test_aggregation_classifies_files(self):
        s = stats("p", [1, 2, 200, 600], deletes_mb=[1, 1])
        assert s.data_file_count == 4
        assert s.small_file_count == 2
        assert s.small_file_bytes == 3 * MB
        assert s.large_file_count == 1
        assert s.position_delete_file_count == 2
        assert s.delete_file_count == 2
        assert s.data_bytes == 803 * MB
        assert s.record_count == 803_000

    def test_equality_deletes(self, config):
        k = key()
        fs = files(k, [100]) + files(k, [1, 2], FileContent.EQUALITY_DELETES)
        (s,) = aggregate_files(fs, config.min_file_size, config.max_file_size)
        assert s.equality_delete_file_count == 2
        assert s.delete_bytes == 3 * MB
        assert s.delete_record_count == 3000

    def test_boundaries(self, config):
        k = key()
        fs = [FileInfo(k, config.min_file_size), FileInfo(k, config.max_file_size),
              FileInfo(k, config.min_file_size - 1), FileInfo(k, config.max_file_size + 1)]
        (s,) = aggregate_files(fs, config.min_file_size, config.max_file_size)
        assert s.small_file_count == 1
        assert s.large_file_count == 1

    def test_mean_and_stddev(self):
        s = stats("p", [10, 20, 30])
        assert s.mean_file_size == pytest.approx(20 * MB)
        assert s.file_size_stddev == pytest.approx(math.sqrt(200 / 3) * MB)

    def test_empty(self):
        s = PartitionStats(partition=key())
        assert s.mean_file_size == 0
        assert s.file_size_stddev == 0
        assert s.small_file_ratio == 0
        assert s.ideal_file_count(256 * MB) == 0
        assert s.fragmentation(256 * MB) == 0
        assert s.delete_ratio == 0

    def test_delete_ratio(self):
        assert stats("p", [100], [10]).delete_ratio == pytest.approx(0.1)
        assert stats("p", [], [10]).delete_ratio == 1.0

    def test_ideal_and_fragmentation(self):
        s = stats("p", [10] * 100)  # 1000 MiB
        assert s.ideal_file_count(256 * MB) == 4
        assert s.fragmentation(256 * MB) == 25

    def test_single_tiny_file_is_not_fragmented(self):
        assert stats("p", [1]).fragmentation(256 * MB) == 1

    def test_to_dict(self):
        d = stats("p", [1, 2]).to_dict()
        assert d["partition"] == {"day": "p"}
        assert d["small_file_count"] == 2

    def test_aggregate_groups_and_sorts(self, config):
        fs = files(key("b"), [1]) + files(key("a"), [1, 2])
        out = aggregate_files(fs, config.min_file_size, config.max_file_size)
        assert [s.partition for s in out] == [key("a"), key("b")]
        assert [s.data_file_count for s in out] == [2, 1]


class TestCompactionPlan:
    def make_plan(self):
        parts = [stats("bad", [1] * 500), stats("good", [256] * 4), stats("bad2", [2] * 300)]
        return recommend(parts, CompactionConfig(), table_name="db.t")

    def test_sequence_protocol(self):
        plan = self.make_plan()
        assert len(plan) == 2
        assert bool(plan)
        assert plan[0] is next(iter(plan))
        assert {str(k) for k in plan.partition_keys} == {"day=bad", "day=bad2"}
        assert plan.partitions[0] in ({"day": "bad"}, {"day": "bad2"})

    def test_evaluated_includes_skipped(self):
        plan = self.make_plan()
        assert len(plan.evaluated) == 3
        skipped = [r for r in plan.evaluated if not r.recommended]
        assert skipped[0].skipped_because == "no trigger fired"

    def test_totals_and_summary(self):
        plan = self.make_plan()
        s = plan.summary()
        assert s["partitions_recommended"] == 2
        assert s["files_before"] == 800
        assert s["files_after"] == 5  # 500 MiB → 2 files, 600 MiB → 3 files
        assert plan.total_rewrite_bytes == 1100 * MB
        assert plan.total_files_removed == 795
        assert plan.total_compaction_cost > 0
        assert plan.total_benefit_per_scan > 0

    def test_json(self):
        data = json.loads(self.make_plan().to_json())
        assert data["summary"]["table"] == "db.t"
        assert data["recommendations"][0]["reasons"]

    def test_repr(self):
        assert "recommended=2/3" in repr(self.make_plan())

    def test_empty_plan_is_falsy(self):
        assert not recommend([stats("good", [256] * 4)])

    def test_recommendation_to_dict_handles_infinity(self):
        plan = recommend([stats("good", [256] * 4)])
        d = plan.evaluated[0].to_dict()
        assert d["break_even_scans"] is None
