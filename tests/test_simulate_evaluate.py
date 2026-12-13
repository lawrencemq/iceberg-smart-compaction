import math

import pytest

from iceberg_smart_compaction import (
    MB,
    CompactionConfig,
    FileContent,
    aggregate_files,
    recommend,
)
from iceberg_smart_compaction.evaluate import (
    compact_everything_config,
    evaluate_baseline,
    evaluate_plan,
    simulate_files_after,
    sweep,
)
from iceberg_smart_compaction.simulate import (
    ARCHETYPES,
    DEFAULT_MIX,
    archetype_of,
    generate_table,
)


class TestSimulate:
    def test_reproducible(self):
        assert generate_table(seed=3) == generate_table(seed=3)
        assert generate_table(seed=3) != generate_table(seed=4)

    def test_mix_counts(self):
        files = generate_table({"healthy": 3, "streaming": 2}, seed=1)
        parts = {f.partition for f in files}
        assert len(parts) == 5
        assert sorted({archetype_of(p) for p in parts}) == ["healthy", "streaming"]

    def test_unknown_archetype(self):
        with pytest.raises(ValueError):
            generate_table({"bogus": 1})

    def test_default_mix_covers_every_archetype(self):
        assert set(DEFAULT_MIX) == set(ARCHETYPES)

    @pytest.mark.parametrize("name", sorted(ARCHETYPES))
    def test_archetype_shapes(self, name, config):
        files = generate_table({name: 5}, seed=11)
        stats = aggregate_files(files, config.min_file_size, config.max_file_size)
        assert len(stats) == 5
        for s in stats:
            if name == "healthy":
                assert s.small_file_count == 0 and s.large_file_count == 0
            elif name == "streaming":
                assert s.small_file_ratio > 0.95 and s.data_file_count >= 200
            elif name == "cdc":
                assert s.delete_file_count > 0
            elif name == "single_small":
                assert s.data_file_count == 1
            elif name == "oversized":
                assert s.large_file_count == s.data_file_count
            elif name == "near_target":
                assert all(True for _ in [s]) and s.small_file_ratio == 1.0

    def test_archetype_of_unpartitioned(self):
        from iceberg_smart_compaction import PartitionKey

        assert archetype_of(PartitionKey()) == ""


class TestEvaluate:
    def test_baseline_is_the_ceiling(self, synthetic_stats, config):
        base = evaluate_baseline(synthetic_stats, config)
        assert base.temperature is None
        assert base.benefit_captured == pytest.approx(1.0)
        assert base.relative_cost == pytest.approx(1.0)
        assert base.efficiency == pytest.approx(1.0)

    def test_sweep_shape(self, synthetic_stats):
        evals = sweep(synthetic_stats)
        assert [e.temperature for e in evals] == [i / 10 for i in range(11)]
        captured = [e.benefit_captured for e in evals]
        assert captured == sorted(captured)
        cost = [e.relative_cost for e in evals]
        assert cost == sorted(cost)

    def test_smart_beats_naive_on_efficiency(self, synthetic_stats):
        """The headline claim: low temperatures buy benefit more cheaply."""
        for e in sweep(synthetic_stats, [0.0, 0.25, 0.5]):
            assert e.efficiency > 1.1, e
        frugal = sweep(synthetic_stats, [0.0])[0]
        assert frugal.benefit_captured > 0.5
        assert frugal.relative_cost < 0.5

    def test_break_even_and_net_savings(self, synthetic_stats, config):
        e = sweep(synthetic_stats, [0.5], config)[0]
        be = e.break_even_scans
        assert e.net_savings(be) == pytest.approx(0, abs=1)
        assert e.net_savings(0) == -e.compaction_cost
        assert e.net_savings(be * 2) > 0

    def test_empty_plan_evaluation(self, config):
        from conftest import stats

        st = [stats("ok", [256] * 4)]
        e = evaluate_plan(st, recommend(st, config), config)
        assert e.benefit_per_scan == 0
        assert math.isinf(e.break_even_scans)
        assert e.benefit_captured == 0 and e.relative_cost == 0 and e.efficiency == 0
        assert e.to_dict()["break_even_scans"] is None

    def test_file_counts(self, synthetic_stats, config):
        e = sweep(synthetic_stats, [1.0], config)[0]
        assert e.data_files_after < e.data_files_before
        assert e.delete_files_after < e.delete_files_before
        assert e.partitions_total == len(synthetic_stats)
        d = e.to_dict()
        assert d["label"] == "t=1.00"
        assert 0 < d["scan_cost_reduction"] < 1

    def test_compact_everything_config(self):
        c = compact_everything_config(CompactionConfig(max_partitions=1))
        assert c.max_partitions is None
        assert math.isinf(c.threshold("max_break_even_scans"))


class TestSimulateFilesAfter:
    def test_matches_plan_file_counts(self, config):
        files = generate_table(seed=5)
        stats = aggregate_files(files, config.min_file_size, config.max_file_size)
        plan = recommend(stats, config.with_temperature(1.0))
        after = simulate_files_after(files, plan, config)
        after_stats = {s.partition: s for s in
                       aggregate_files(after, config.min_file_size, config.max_file_size)}
        for r in plan:
            assert after_stats[r.partition].data_file_count == r.files_after
        # bytes conserved for data files
        data = lambda fs: sum(f.file_size_in_bytes for f in fs if f.content == FileContent.DATA)  # noqa: E731
        assert data(after) == data(files)

    def test_untouched_when_not_recommended(self, config):
        files = generate_table({"healthy": 3}, seed=1)
        stats = aggregate_files(files, config.min_file_size, config.max_file_size)
        plan = recommend(stats, config)
        assert simulate_files_after(files, plan, config) == files

    def test_split_large(self):
        cfg = CompactionConfig(temperature=1.0, split_large_files=True,
                               max_break_even_scans=math.inf)
        from conftest import files as mk
        from conftest import key

        fs = mk(key("big"), [2048, 100, 50])
        st = aggregate_files(fs, cfg.min_file_size, cfg.max_file_size)
        plan = recommend(st, cfg)
        assert len(plan) == 1
        after = simulate_files_after(fs, plan, cfg)
        assert max(f.file_size_in_bytes for f in after) <= 256 * MB
