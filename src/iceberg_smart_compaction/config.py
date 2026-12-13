"""Configuration and the *temperature* knob.

``temperature`` is a single number in ``[0, 1]`` that slides every decision
threshold between two curated end points:

* ``0.0``: **frugal**. Only partitions that obviously need compaction and pay
  it back within a couple of scans. Minimises compaction compute.
* ``1.0``: **eager**. Anything with measurable fragmentation is compacted.
  Maximises query speed and spends compute to get it.

Any threshold can also be pinned explicitly, in which case it ignores the
temperature. :meth:`CompactionConfig.resolved` returns the concrete values.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, fields, replace
from typing import Any

from .models import MB

PRESETS: dict[str, float] = {
    "frugal": 0.0,
    "conservative": 0.25,
    "balanced": 0.5,
    "aggressive": 0.75,
    "eager": 1.0,
}

DEFAULT_TEMPERATURE = 0.5


def resolve_temperature(temperature: float | str | None) -> float:
    """Accept a float in ``[0, 1]`` or a preset name (see :data:`PRESETS`)."""
    if temperature is None:
        return DEFAULT_TEMPERATURE
    if isinstance(temperature, str):
        try:
            return PRESETS[temperature.strip().lower()]
        except KeyError:
            raise ValueError(
                f"Unknown temperature preset {temperature!r}; "
                f"choose one of {sorted(PRESETS)} or a number in [0, 1]"
            ) from None
    t = float(temperature)
    if not 0.0 <= t <= 1.0 or math.isnan(t):
        raise ValueError(f"temperature must be within [0, 1], got {temperature!r}")
    return t


def _lin(cold: float, hot: float, t: float) -> float:
    return cold + (hot - cold) * t


def _geo(cold: float, hot: float, t: float) -> float:
    """Geometric interpolation: thresholds that span orders of magnitude."""
    return float(cold * (hot / cold) ** t)


# (cold value at t=0, hot value at t=1, interpolation)
_TEMPERATURE_CURVES: dict[str, tuple[float, float, str]] = {
    "min_small_files": (32.0, 2.0, "geo"),
    "min_small_file_ratio": (0.75, 0.10, "lin"),
    "outlier_zscore": (5.0, 1.5, "lin"),
    "max_break_even_scans": (6.0, 250.0, "geo"),
    "min_delete_files": (32.0, 1.0, "geo"),
    "min_delete_ratio": (0.20, 0.01, "geo"),
}


@dataclass(frozen=True)
class CompactionConfig:
    """All knobs. Defaults follow common Iceberg best practice (128 MiB to 512 MiB files).

    Temperature-driven thresholds default to ``None`` (derive from ``temperature``).
    Setting one explicitly pins it regardless of temperature.
    """

    temperature: float = DEFAULT_TEMPERATURE

    # --- what "healthy" looks like -------------------------------------------
    target_file_size: int = 256 * MB
    """The size compaction writes (Iceberg ``write.target-file-size-bytes``)."""
    min_file_size: int = 128 * MB
    """Files below this are *small*."""
    max_file_size: int = 512 * MB
    """Files above this are *large*."""

    # --- cost model (see docs/cost-model.md) ---------------------------------
    file_open_cost: int = 4 * MB
    """Fixed per-file read overhead in byte-equivalents (Spark's ``openCostInBytes``)."""
    rewrite_cost_factor: float = 2.0
    """Cost per rewritten byte relative to a scanned byte (read once + write once)."""
    delete_apply_factor: float = 1.0
    """Extra cost per delete-file byte applied at read time."""

    # --- temperature-driven thresholds (None = derive) -----------------------
    min_small_files: int | None = None
    """'Obvious' trigger: at least this many small files..."""
    min_small_file_ratio: float | None = None
    """...making up at least this fraction of the partition's data files."""
    outlier_zscore: float | None = None
    """Statistical trigger: robust z-score of fragmentation versus sibling partitions."""
    max_break_even_scans: float | None = None
    """Cost gate: reject when it takes more than this many full scans to repay."""
    min_delete_files: int | None = None
    """Delete trigger: at least this many delete files, or..."""
    min_delete_ratio: float | None = None
    """...delete bytes at least this fraction of data bytes."""

    # --- non-temperature behaviour -------------------------------------------
    min_input_files: int = 2
    """Never recommend a partition with fewer data files to merge than this."""
    split_large_files: bool = False
    """Also flag partitions whose files exceed ``max_file_size``."""
    max_partitions: int | None = None
    """Budget: at most this many partitions (best score first)."""
    max_rewrite_bytes: int | None = None
    """Budget: at most this many bytes rewritten in total (best score first)."""

    def __post_init__(self) -> None:
        object.__setattr__(self, "temperature", resolve_temperature(self.temperature))
        if not 0 < self.min_file_size <= self.target_file_size <= self.max_file_size:
            raise ValueError(
                "expected 0 < min_file_size <= target_file_size <= max_file_size, got "
                f"{self.min_file_size}, {self.target_file_size}, {self.max_file_size}"
            )
        if self.file_open_cost < 0 or self.rewrite_cost_factor <= 0:
            raise ValueError("file_open_cost must be >= 0 and rewrite_cost_factor > 0")
        if self.min_input_files < 2:
            raise ValueError("min_input_files must be >= 2 (merging one file achieves nothing)")
        for name in ("max_partitions", "max_rewrite_bytes"):
            v = getattr(self, name)
            if v is not None and v < 0:
                raise ValueError(f"{name} must be >= 0")

    @classmethod
    def from_temperature(cls, temperature: float | str, **overrides: Any) -> CompactionConfig:
        return cls(temperature=resolve_temperature(temperature), **overrides)

    def with_temperature(self, temperature: float | str) -> CompactionConfig:
        return replace(self, temperature=resolve_temperature(temperature))

    def threshold(self, name: str) -> float:
        """Concrete value of a temperature-driven threshold."""
        if name not in _TEMPERATURE_CURVES:
            raise KeyError(name)
        explicit = getattr(self, name)
        if explicit is not None:
            return float(explicit)
        cold, hot, kind = _TEMPERATURE_CURVES[name]
        f = _geo if kind == "geo" else _lin
        return f(cold, hot, self.temperature)

    def resolved(self) -> dict[str, Any]:
        """Every setting with temperature-driven values filled in."""
        out = {f.name: getattr(self, f.name) for f in fields(self)}
        for name in _TEMPERATURE_CURVES:
            out[name] = self.threshold(name)
        return out
