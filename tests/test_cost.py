import math

import pytest
from conftest import stats

from iceberg_smart_compaction import MB, CompactionConfig
from iceberg_smart_compaction.cost import estimate_rewrite, packed_file_count, scan_cost


def test_packed_file_count():
    assert packed_file_count(0, 256 * MB) == 0
    assert packed_file_count(1, 256 * MB) == 1
    assert packed_file_count(256 * MB, 256 * MB) == 1
    assert packed_file_count(256 * MB + 1, 256 * MB) == 2


def test_scan_cost_components(config):
    assert scan_cost(100, 0, 0, 0, config) == 100
    assert scan_cost(0, 2, 0, 0, config) == 2 * config.file_open_cost
    assert scan_cost(0, 0, 10, 1, config) == 10 * 2 + config.file_open_cost


def test_bin_pack_small_files(config):
    s = stats("p", [1] * 1000)  # 1000 MiB in 1000 files
    est = estimate_rewrite(s, config)
    assert est.files_before == 1000
    assert est.files_after == 4
    assert est.rewrite_bytes == 1000 * MB
    assert est.rewrite_file_count == 1000
    # benefit = 996 files × 4 MiB open cost
    assert est.benefit_per_scan == pytest.approx(996 * 4 * MB)
    assert est.compaction_cost == pytest.approx(2 * 1000 * MB + 1000 * 4 * MB)
    assert est.break_even_scans == pytest.approx(6000 / 3984)
    assert est.score == pytest.approx(1 / est.break_even_scans)


def test_healthy_files_untouched(config):
    s = stats("p", [256] * 5 + [1] * 10)
    est = estimate_rewrite(s, config)
    assert est.files_after == 5 + 1
    assert est.rewrite_bytes == 10 * MB


def test_no_benefit_is_infinite_break_even(config):
    est = estimate_rewrite(stats("p", [256] * 4), config)
    assert est.benefit_per_scan == 0
    assert math.isinf(est.break_even_scans)
    assert est.score == 0


def test_full_rewrite_clears_deletes(config):
    s = stats("p", [256] * 4, deletes_mb=[1] * 50)
    est = estimate_rewrite(s, config, full_rewrite=True)
    assert est.delete_files_removed == 50
    assert est.rewrite_bytes == 1024 * MB
    assert est.files_after == 4
    expected_benefit = 50 * MB * 2 + 50 * config.file_open_cost
    assert est.benefit_per_scan == pytest.approx(expected_benefit)


def test_include_large_splits(config):
    s = stats("p", [2048])
    est = estimate_rewrite(s, config, include_large=True)
    assert est.files_after == 8
    assert est.rewrite_bytes == 2048 * MB
    assert est.benefit_per_scan == 0  # more files = more open cost; splitting isn't "free"


def test_cost_model_knobs():
    s = stats("p", [1] * 100)
    cheap = estimate_rewrite(s, CompactionConfig(rewrite_cost_factor=1.0))
    pricey = estimate_rewrite(s, CompactionConfig(rewrite_cost_factor=4.0))
    assert cheap.compaction_cost < pricey.compaction_cost
    no_open = estimate_rewrite(s, CompactionConfig(file_open_cost=0))
    assert no_open.benefit_per_scan == 0
