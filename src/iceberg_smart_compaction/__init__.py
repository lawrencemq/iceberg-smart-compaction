"""iceberg-smart-compaction: compact the Iceberg partitions that matter, skip the rest.

Quick start::

    from iceberg_smart_compaction import plan_compaction, rank_partitions

    plan = plan_compaction(table, temperature="balanced")   # what to compact
    for rec in plan:
        print(rec.partition, rec.reasons, rec.break_even_scans)

    for impact in rank_partitions(table)[:10]:              # how much each would matter
        print(impact.partition, impact.priority, impact.importance)
"""

from .__about__ import __version__
from .advisor import recommend
from .api import load_partition_stats, plan_compaction
from .config import PRESETS, CompactionConfig
from .models import (
    GB,
    MB,
    CompactionPlan,
    FileContent,
    FileInfo,
    PartitionKey,
    PartitionRecommendation,
    PartitionStats,
    Reason,
    aggregate_files,
)
from .ranking import PartitionImpact, Priority, rank_partitions, rank_stats
from .sql import PartitionField

__all__ = [
    "GB",
    "MB",
    "PRESETS",
    "CompactionConfig",
    "CompactionPlan",
    "FileContent",
    "FileInfo",
    "PartitionField",
    "PartitionImpact",
    "PartitionKey",
    "PartitionRecommendation",
    "PartitionStats",
    "Priority",
    "Reason",
    "__version__",
    "aggregate_files",
    "load_partition_stats",
    "plan_compaction",
    "rank_partitions",
    "rank_stats",
    "recommend",
]
