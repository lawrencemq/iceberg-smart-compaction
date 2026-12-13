import math

import pytest
from conftest import healthy_sizes, key, stats

from iceberg_smart_compaction import MB, CompactionConfig, Reason, recommend
from iceberg_smart_compaction.advisor import (
    evaluate_partition,
    fragmentation_zscores,
    robust_zscores,
)


class TestRobustZ:
    def test_too_few_values(self):
        assert robust_zscores([1.0, 50.0]) == [0.0, 0.0]

    def test_identical_values(self):
        assert robust_zscores([2.0] * 10) == [0.0] * 10

    def test_outlier_stands_out(self):
        z = robust_zscores([1.0, 1.1, 0.9, 1.05, 0.95, 10.0])
        assert z[-1] > 10
        assert all(abs(v) < 2 for v in z[:-1])

    def test_mad_zero_fallback(self):
        # Most values identical → MAD is 0; mean-absolute-deviation fallback kicks in.
        z = robust_zscores([0.0] * 8 + [5.0])
        assert z[-1] > 0
        assert z[0] == 0

    def test_fragmentation_zscores_skip_empty(self, config):
        from iceberg_smart_compaction import PartitionStats

        parts = [stats(str(i), healthy_sizes()) for i in range(5)]
        parts.append(PartitionStats(partition=key("empty")))
        parts.append(stats("frag", [10] * 50))
        z = fragmentation_zscores(parts, config)
        assert z[5] == 0.0
        assert z[6] == max(z)


class TestTriggers:
    def test_streaming_partition_is_obvious_at_every_temperature(self):
        s = stats("stream", [2] * 2000)
        for t in (0.0, 0.25, 0.5, 0.75, 1.0):
            r = evaluate_partition(s, CompactionConfig(temperature=t))
            assert r.recommended, (t, r.skipped_because)
            assert Reason.SMALL_FILES in r.reasons

    def test_healthy_partition_never_recommended(self):
        s = stats("ok", healthy_sizes(20))
        for t in (0.0, 0.5, 1.0):
            r = evaluate_partition(s, CompactionConfig(temperature=t))
            assert not r.recommended
            assert r.skipped_because == "no trigger fired"

    def test_single_small_file_never_recommended(self):
        s = stats("one", [5])
        r = evaluate_partition(s, CompactionConfig(temperature=1.0))
        assert not r.recommended

    def test_some_small_files_in_a_healthy_partition_are_ok(self):
        s = stats("mostly", [*healthy_sizes(40), 50, 60, 70])
        r = evaluate_partition(s, CompactionConfig(temperature=0.5))
        assert not r.recommended

    def test_ratio_gate(self):
        # 10 small files but they're only 20% of the partition
        s = stats("p", healthy_sizes(40) + [5] * 10)
        hot = evaluate_partition(s, CompactionConfig(temperature=1.0))
        cold = evaluate_partition(s, CompactionConfig(temperature=0.0))
        assert Reason.SMALL_FILES in hot.reasons
        assert Reason.SMALL_FILES not in cold.reasons

    def test_near_target_files_only_when_eager(self):
        s = stats("near", [110] * 20)
        assert not evaluate_partition(s, CompactionConfig(temperature=0.0)).recommended
        assert evaluate_partition(s, CompactionConfig(temperature=1.0)).recommended

    def test_break_even_gate_message(self):
        s = stats("near", [110] * 40)
        r = evaluate_partition(s, CompactionConfig(temperature=0.0, min_small_files=2,
                                                   min_small_file_ratio=0.0))
        assert not r.recommended
        assert r.skipped_because.startswith("break-even")

    def test_min_input_files(self):
        s = stats("p", [5, 5, 5])
        cfg = CompactionConfig(temperature=1.0, min_input_files=5)
        r = evaluate_partition(s, cfg)
        assert r.reasons and not r.recommended
        assert "fewer than 5" in r.skipped_because

    def test_outlier_trigger(self, config):
        parts = [stats(str(i), healthy_sizes(10)) for i in range(20)]
        parts.append(stats("odd", [20] * 6))  # 6 small files: under min_small_files at t=0.5
        plan = recommend(parts, config)
        odd = next(r for r in plan.evaluated if str(r.partition) == "day=odd")
        assert Reason.FRAGMENTATION_OUTLIER in odd.reasons
        assert Reason.SMALL_FILES not in odd.reasons
        assert odd.fragmentation_zscore > config.threshold("outlier_zscore")

    def test_outlier_needs_small_files(self, config):
        r = evaluate_partition(stats("p", healthy_sizes(10)), config, zscore=100.0)
        assert Reason.FRAGMENTATION_OUTLIER not in r.reasons

    def test_delete_trigger_full_rewrite(self, config):
        s = stats("cdc", healthy_sizes(4), deletes_mb=[2] * 40)
        r = evaluate_partition(s, config)
        assert r.recommended
        assert r.reasons == [Reason.DELETE_FILES]
        assert r.rewrite_bytes == s.data_bytes

    def test_delete_ratio_trigger(self):
        s = stats("cdc", healthy_sizes(2), deletes_mb=[100])
        cfg = CompactionConfig(temperature=0.5, min_delete_files=1000)
        r = evaluate_partition(s, cfg)
        assert Reason.DELETE_FILES in r.reasons

    def test_delete_fallback_to_layout_only(self):
        # Deletes too costly to apply (huge partition, one tiny delete file), but small files
        # are still worth packing → fall back to bin-pack and drop the delete reason.
        s = stats("p", [1024] * 40 + [1] * 200, deletes_mb=[0.01])
        cfg = CompactionConfig(temperature=0.0, min_delete_files=1, max_break_even_scans=6)
        r = evaluate_partition(s, cfg)
        assert r.recommended
        assert Reason.DELETE_FILES not in r.reasons
        assert Reason.SMALL_FILES in r.reasons

    def test_large_files_only_when_enabled(self):
        s = stats("big", [2048, 2048])
        off = evaluate_partition(s, CompactionConfig(temperature=1.0))
        on = evaluate_partition(s, CompactionConfig(temperature=1.0, split_large_files=True))
        assert Reason.LARGE_FILES not in off.reasons
        assert Reason.LARGE_FILES in on.reasons
        # Splitting is a policy: recommended even though the scan model sees no benefit.
        assert on.recommended and on.benefit_per_scan == 0


class TestRecommend:
    def test_sorted_by_score(self, synthetic_stats, config):
        plan = recommend(synthetic_stats, config)
        scores = [r.score for r in plan]
        assert scores == sorted(scores, reverse=True)

    def test_empty_input(self, config):
        plan = recommend([], config)
        assert len(plan) == 0 and plan.evaluated == []

    def test_default_config(self, synthetic_stats):
        assert recommend(synthetic_stats).temperature == 0.5

    def test_monotonic_in_temperature(self, synthetic_stats):
        """A hotter temperature never drops a partition a colder one chose."""
        prev: set = set()
        for t in [i / 20 for i in range(21)]:
            chosen = set(recommend(synthetic_stats, CompactionConfig(temperature=t))
                         .partition_keys)
            assert prev <= chosen, t
            prev = chosen

    @pytest.mark.parametrize("seed", range(5))
    def test_monotonic_many_seeds(self, seed, config):
        from iceberg_smart_compaction import aggregate_files
        from iceberg_smart_compaction.simulate import generate_table

        st = aggregate_files(generate_table(seed=seed), config.min_file_size,
                             config.max_file_size)
        sizes = [len(recommend(st, config.with_temperature(t / 4))) for t in range(5)]
        assert sizes == sorted(sizes)

    def test_frugal_picks_only_high_payback(self, synthetic_stats):
        plan = recommend(synthetic_stats, CompactionConfig(temperature=0.0))
        assert plan and all(r.break_even_scans <= 6 for r in plan)

    def test_budget_max_partitions(self, synthetic_stats, config):
        full = recommend(synthetic_stats, config)
        capped = recommend(synthetic_stats, CompactionConfig(max_partitions=3))
        assert len(capped) == 3
        assert capped.partition_keys == full.partition_keys[:3]
        over = [r for r in capped.evaluated if r.skipped_because == "over budget"]
        assert len(over) == len(full) - 3

    def test_budget_max_bytes_skips_big_keeps_small(self, config):
        big = stats("big", [10] * 1000)       # 10 GB
        small = stats("small", [1] * 300)     # 300 MB
        cfg = CompactionConfig(max_rewrite_bytes=1024 * MB)
        plan = recommend([big, small], cfg)
        assert [str(k) for k in plan.partition_keys] == ["day=small"]
        assert plan.total_rewrite_bytes <= 1024 * MB

    def test_zero_budget(self, synthetic_stats):
        assert len(recommend(synthetic_stats, CompactionConfig(max_partitions=0))) == 0

    def test_multiple_specs_are_separate(self, config):
        a = stats(key("x", spec_id=0), [1] * 100)
        b = stats(key("x", spec_id=1), [1] * 100)
        plan = recommend([a, b], config)
        assert len(plan) == 2

    def test_zscore_reported(self, synthetic_stats, config):
        plan = recommend(synthetic_stats, config)
        assert any(r.fragmentation_zscore > 0 for r in plan.evaluated)
        assert all(math.isfinite(r.fragmentation_zscore) for r in plan.evaluated)
