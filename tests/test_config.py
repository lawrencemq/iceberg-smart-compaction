import itertools
import math

import pytest

from iceberg_smart_compaction import MB, PRESETS, CompactionConfig
from iceberg_smart_compaction.config import resolve_temperature

THRESHOLDS = ["min_small_files", "min_small_file_ratio", "outlier_zscore",
              "max_break_even_scans", "min_delete_files", "min_delete_ratio"]


@pytest.mark.parametrize("name,value", sorted(PRESETS.items()))
def test_presets(name, value):
    assert resolve_temperature(name) == value
    assert resolve_temperature(name.upper() + " ") == value


def test_default_temperature():
    assert resolve_temperature(None) == 0.5
    assert CompactionConfig().temperature == 0.5


@pytest.mark.parametrize("bad", [-0.1, 1.1, float("nan"), "lukewarm"])
def test_invalid_temperature(bad):
    with pytest.raises(ValueError):
        resolve_temperature(bad)


def test_config_accepts_preset_string():
    assert CompactionConfig(temperature="aggressive").temperature == 0.75  # type: ignore[arg-type]


@pytest.mark.parametrize("name", THRESHOLDS)
def test_thresholds_move_towards_eager(name):
    """Every threshold must get easier to pass as temperature rises."""
    values = [CompactionConfig(temperature=t / 10).threshold(name) for t in range(11)]
    increasing = name == "max_break_even_scans"
    pairs = list(itertools.pairwise(values))
    if increasing:
        assert all(a < b for a, b in pairs), values
    else:
        assert all(a > b for a, b in pairs), values


def test_end_points():
    cold, hot = CompactionConfig(temperature=0.0), CompactionConfig(temperature=1.0)
    assert cold.threshold("min_small_files") == pytest.approx(32)
    assert hot.threshold("min_small_files") == pytest.approx(2)
    assert cold.threshold("max_break_even_scans") == pytest.approx(6)
    assert hot.threshold("max_break_even_scans") == pytest.approx(250)


def test_explicit_threshold_pins_value():
    c = CompactionConfig(temperature=0.0, min_small_files=3)
    assert c.threshold("min_small_files") == 3
    assert c.with_temperature(1.0).threshold("min_small_files") == 3


def test_unknown_threshold():
    with pytest.raises(KeyError):
        CompactionConfig().threshold("nope")


def test_resolved_contains_everything():
    r = CompactionConfig().resolved()
    for name in THRESHOLDS:
        assert isinstance(r[name], float)
    assert r["target_file_size"] == 256 * MB


def test_from_temperature():
    c = CompactionConfig.from_temperature("frugal", target_file_size=200 * MB)
    assert c.temperature == 0.0
    assert c.target_file_size == 200 * MB


@pytest.mark.parametrize("kwargs", [
    {"min_file_size": 0},
    {"min_file_size": 300 * MB},
    {"max_file_size": 200 * MB},
    {"file_open_cost": -1},
    {"rewrite_cost_factor": 0},
    {"min_input_files": 1},
    {"max_partitions": -1},
    {"max_rewrite_bytes": -1},
])
def test_validation(kwargs):
    with pytest.raises(ValueError):
        CompactionConfig(**kwargs)


def test_infinite_explicit_threshold_allowed():
    assert math.isinf(CompactionConfig(max_break_even_scans=math.inf)
                      .threshold("max_break_even_scans"))
