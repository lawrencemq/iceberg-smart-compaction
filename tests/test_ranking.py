import math

import pytest
from conftest import healthy_sizes, stats

from iceberg_smart_compaction import (
    MB,
    CompactionConfig,
    Priority,
    rank_partitions,
    rank_stats,
)
from iceberg_smart_compaction.ranking import classify_priority, impact_of


def test_importance_sums_to_one(synthetic_stats):
    impacts = rank_stats(synthetic_stats)
    assert sum(i.importance for i in impacts) == pytest.approx(1.0)
    assert len(impacts) == len(synthetic_stats)


def test_sorted_by_importance(synthetic_stats):
    imp = [i.importance for i in rank_stats(synthetic_stats)]
    assert imp == sorted(imp, reverse=True)


def test_all_partitions_returned_even_healthy():
    impacts = rank_stats([stats("ok", healthy_sizes()), stats("bad", [1] * 500)])
    assert [str(i.partition) for i in impacts] == ["day=bad", "day=ok"]
    ok = impacts[1]
    assert ok.importance == 0
    assert ok.priority is Priority.NONE
    assert ok.files_removed == 0
    assert ok.mean_file_size_change == pytest.approx(1.0)
    assert not ok.recommended


def test_impact_numbers():
    (i,) = rank_stats([stats("bad", [1] * 1000)])
    assert i.files_before == 1000
    assert i.files_after == 4
    assert i.file_count_reduction == pytest.approx(0.996)
    assert i.mean_file_size_before == pytest.approx(1 * MB)
    assert i.mean_file_size_after == pytest.approx(250 * MB)
    assert i.mean_file_size_change == pytest.approx(250)
    assert 0.7 < i.scan_cost_reduction < 0.9
    assert i.importance == 1.0
    assert i.priority is Priority.CRITICAL
    assert i.recommended
    assert i.reasons


def test_deletes_counted():
    (i,) = rank_stats([stats("cdc", healthy_sizes(4), deletes_mb=[1] * 30)])
    assert i.delete_files_before == 30
    assert i.delete_files_after == 0
    assert i.files_removed == 0
    assert i.benefit_per_scan > 0


def test_temperature_only_changes_recommended_flag():
    parts = [stats("trickle", [20, 20, 20])] + [stats(str(n), healthy_sizes()) for n in range(9)]
    cold = {str(i.partition): i for i in rank_stats(parts, CompactionConfig(temperature=0))}
    hot = {str(i.partition): i for i in rank_stats(parts, CompactionConfig(temperature=1))}
    assert cold["day=trickle"].importance == hot["day=trickle"].importance
    assert not cold["day=trickle"].recommended
    assert hot["day=trickle"].recommended


@pytest.mark.parametrize("reduction,be,expected", [
    (0.8, 1.5, Priority.CRITICAL),
    (0.8, 5, Priority.HIGH),
    (0.3, 5, Priority.HIGH),
    (0.1, 20, Priority.MEDIUM),
    (0.01, 20, Priority.LOW),
    (0.5, 500, Priority.LOW),
    (0.0, 1, Priority.NONE),
    (0.5, math.inf, Priority.NONE),
])
def test_classify_priority(reduction, be, expected):
    assert classify_priority(reduction, be) is expected


def test_impact_of_without_verdict(config):
    i = impact_of(stats("p", [1] * 10), config)
    assert not i.recommended
    assert i.reasons == ()
    assert i.importance == 0.0


def test_to_dict():
    (i,) = rank_stats([stats("ok", healthy_sizes())])
    d = i.to_dict()
    assert d["break_even_scans"] is None
    assert d["priority"] == "none"
    assert d["partition"] == {"day": "ok"}


def test_rank_partitions_accepts_stats_iterable(synthetic_stats):
    impacts = rank_partitions(synthetic_stats, temperature="frugal")
    assert impacts[0].importance >= impacts[-1].importance
    assert sum(i.recommended for i in impacts) == len(
        __import__("iceberg_smart_compaction").plan_compaction(synthetic_stats, "frugal"))


def test_split_large_considered_when_enabled():
    cfg = CompactionConfig(split_large_files=True)
    (i,) = rank_stats([stats("big", [2048])], cfg)
    assert i.files_after == 8
