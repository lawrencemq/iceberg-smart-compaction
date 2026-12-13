"""Adapters that turn an Iceberg table into per-partition statistics."""

from __future__ import annotations

from typing import Any

from ..config import CompactionConfig
from ..models import FileInfo, PartitionStats, aggregate_files

__all__ = ["partition_stats_from_files"]


def partition_stats_from_files(
    files: Any, config: CompactionConfig | None = None
) -> list[PartitionStats]:
    """Aggregate an iterable of :class:`FileInfo` (any engine, or hand-built)."""
    config = config or CompactionConfig()
    return aggregate_files(
        (f for f in files if isinstance(f, FileInfo)), config.min_file_size, config.max_file_size
    )
