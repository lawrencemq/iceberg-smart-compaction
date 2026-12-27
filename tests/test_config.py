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
    {"min_file_size": 256 * MB},  # must be strictly below the target (Iceberg requires it)
    {"target_file_size": 256 * MB, "max_file_size": 256 * MB},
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


# ------------------------------------------------------------------- file sizes
import dataclasses  # noqa: E402
import warnings  # noqa: E402

from iceberg_smart_compaction.config import (  # noqa: E402
    TARGET_FILE_SIZE_PROPERTY,
    parse_target_file_size,
)


def props(mb):
    return {TARGET_FILE_SIZE_PROPERTY: str(mb * MB)}


def sizes(c):
    return (c.target_file_size // MB, c.min_file_size // MB, c.max_file_size // MB)


class TestFileSizes:
    def test_defaults(self):
        c = CompactionConfig()
        assert sizes(c) == (256, 128, 512)
        assert c.file_size_source == "default"
        assert all(c.is_auto(n) for n in ("target_file_size", "min_file_size", "max_file_size"))

    def test_table_property_sets_target_and_scales_min_max(self):
        c = CompactionConfig().with_table_properties(props(512))
        assert sizes(c) == (512, 256, 1024)
        assert c.file_size_source == "table"
        assert c.table_target_file_size == 512 * MB

    def test_explicit_target_overrides_table(self):
        c = CompactionConfig(target_file_size=128 * MB).with_table_properties(props(512))
        assert sizes(c) == (128, 64, 256)
        assert c.file_size_source == "config"

    def test_explicit_min_kept_with_table_target(self):
        c = CompactionConfig(min_file_size=100 * MB).with_table_properties(props(512))
        assert sizes(c) == (512, 100, 1024)
        assert not c.is_auto("min_file_size")

    def test_use_table_properties_off(self):
        c = CompactionConfig(use_table_properties=False).with_table_properties(props(512))
        assert sizes(c) == (256, 128, 512)
        assert c.file_size_source == "default"

    def test_table_without_property(self):
        c = CompactionConfig()
        assert c.with_table_properties({}) is c
        assert c.with_table_properties(None) is c
        assert c.with_table_properties({"other": "1"}) is c

    def test_survives_with_temperature_and_replace(self):
        c = CompactionConfig().with_table_properties(props(512))
        assert sizes(c.with_temperature(0.1)) == (512, 256, 1024)
        assert dataclasses.replace(c, max_partitions=3).file_size_source == "table"

    def test_replace_with_new_target_rederives_auto_min_max(self):
        c = dataclasses.replace(CompactionConfig(), target_file_size=1024 * MB)
        assert sizes(c) == (1024, 512, 2048)
        assert c.file_size_source == "config"

    def test_resolving_twice_uses_latest_table(self):
        c = CompactionConfig().with_table_properties(props(512)).with_table_properties(props(64))
        assert sizes(c) == (64, 32, 128)

    def test_conflict_with_table_target_explains(self):
        with pytest.raises(ValueError, match="came from the table"):
            CompactionConfig(min_file_size=200 * MB).with_table_properties(props(128))

    def test_resolved_reports_source(self):
        r = CompactionConfig().with_table_properties(props(512)).resolved()
        assert r["file_size_source"] == "table"
        assert r["target_file_size"] == 512 * MB
        assert "_auto_sizes" not in r

    def test_is_auto_unknown(self):
        with pytest.raises(KeyError):
            CompactionConfig().is_auto("temperature")

    def test_invalid_table_target(self):
        with pytest.raises(ValueError):
            CompactionConfig(table_target_file_size=0)

    @pytest.mark.parametrize("value,expected", [
        ("536870912", 512 * MB), (" 1024 ", 1024), (536870912, 512 * MB), ("", None),
    ])
    def test_parse(self, value, expected):
        assert parse_target_file_size({TARGET_FILE_SIZE_PROPERTY: value}) == expected

    @pytest.mark.parametrize("value", ["abc", "0", "-5"])
    def test_parse_invalid_warns(self, value):
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            assert parse_target_file_size({TARGET_FILE_SIZE_PROPERTY: value}) is None
        assert "ignoring invalid" in str(w[0].message)
