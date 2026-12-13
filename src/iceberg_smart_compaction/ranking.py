"""Rank *every* partition by how much compacting it would matter.

:func:`plan_compaction` answers "what should I compact?". :func:`rank_partitions`
answers "how much would each partition benefit?", including partitions that
the plan skipped, so you can build your own policy, dashboards or alerts.

Each :class:`PartitionImpact` predicts, assuming you compact that partition:

* file count before → after, and the reduction;
* mean data-file size before → after;
* the scan-cost reduction for that partition (%), and how many scans repay it;
* ``importance``: this partition's share (0-1) of all the scan-cost savings
  available in the table. Importances across a table sum to 1.
* ``priority``: a human label (critical / high / medium / low / none).
"""

from __future__ import annotations

import enum
import math
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from .advisor import recommend
from .config import CompactionConfig
from .cost import estimate_rewrite
from .models import PartitionKey, PartitionRecommendation, PartitionStats, Reason


class Priority(str, enum.Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    NONE = "none"


@dataclass(frozen=True)
class PartitionImpact:
    """Predicted effect of compacting one partition."""

    partition: PartitionKey
    importance: float
    """Share (0-1) of the table's total achievable scan-cost savings."""
    priority: Priority
    files_before: int
    files_after: int
    mean_file_size_before: float
    mean_file_size_after: float
    delete_files_before: int
    delete_files_after: int
    scan_cost_reduction: float
    """Fraction (0-1) of this partition's scan cost that compaction removes."""
    benefit_per_scan: float
    compaction_cost: float
    break_even_scans: float
    rewrite_bytes: int
    recommended: bool
    """Whether :func:`plan_compaction` recommends it at the given temperature."""
    reasons: tuple[Reason, ...]
    skipped_because: str | None

    @property
    def files_removed(self) -> int:
        return self.files_before - self.files_after

    @property
    def file_count_reduction(self) -> float:
        """Fraction (0-1) of data files eliminated."""
        return self.files_removed / self.files_before if self.files_before else 0.0

    @property
    def mean_file_size_change(self) -> float:
        """Mean file size after ÷ before (e.g. 25.0 means files get 25× bigger)."""
        if not self.mean_file_size_before:
            return 1.0
        return self.mean_file_size_after / self.mean_file_size_before

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition": self.partition.as_dict(),
            "spec_id": self.partition.spec_id,
            "importance": self.importance,
            "priority": self.priority.value,
            "files_before": self.files_before,
            "files_after": self.files_after,
            "files_removed": self.files_removed,
            "file_count_reduction": self.file_count_reduction,
            "mean_file_size_before": self.mean_file_size_before,
            "mean_file_size_after": self.mean_file_size_after,
            "delete_files_before": self.delete_files_before,
            "delete_files_after": self.delete_files_after,
            "scan_cost_reduction": self.scan_cost_reduction,
            "benefit_per_scan": self.benefit_per_scan,
            "compaction_cost": self.compaction_cost,
            "break_even_scans": (self.break_even_scans
                                 if math.isfinite(self.break_even_scans) else None),
            "rewrite_bytes": self.rewrite_bytes,
            "recommended": self.recommended,
            "reasons": [r.value for r in self.reasons],
            "skipped_because": self.skipped_because,
        }


def classify_priority(scan_cost_reduction: float, break_even_scans: float) -> Priority:
    """Label by how much a partition improves *and* how quickly that pays back.

    ================  =======================  ===================
    priority          scan-cost reduction      break-even within
    ================  =======================  ===================
    critical          ≥ 50 %                   ≤ 2 scans
    high              ≥ 20 %                   ≤ 10 scans
    medium            ≥ 5 %                    ≤ 50 scans
    low               > 0                      any
    none              no measurable benefit
    ================  =======================  ===================
    """
    if scan_cost_reduction <= 0 or not math.isfinite(break_even_scans):
        return Priority.NONE
    if scan_cost_reduction >= 0.5 and break_even_scans <= 2:
        return Priority.CRITICAL
    if scan_cost_reduction >= 0.2 and break_even_scans <= 10:
        return Priority.HIGH
    if scan_cost_reduction >= 0.05 and break_even_scans <= 50:
        return Priority.MEDIUM
    return Priority.LOW


def impact_of(
    stats: PartitionStats,
    config: CompactionConfig,
    verdict: PartitionRecommendation | None = None,
    total_benefit: float = 0.0,
) -> PartitionImpact:
    """Predict the effect of compacting ``stats``.

    Uses the rewrite the plan would choose when the partition is recommended,
    otherwise the most useful rewrite available (applying deletes if it has any,
    splitting oversized files if ``split_large_files`` is on).
    """
    if verdict is not None and verdict.recommended:
        full = Reason.DELETE_FILES in verdict.reasons
        large = Reason.LARGE_FILES in verdict.reasons
    else:
        full = stats.delete_file_count > 0
        large = config.split_large_files and stats.large_file_count > 0
    est = estimate_rewrite(stats, config, full_rewrite=full, include_large=large)
    benefit = est.benefit_per_scan
    reduction = benefit / est.scan_cost_before if est.scan_cost_before else 0.0
    return PartitionImpact(
        partition=stats.partition,
        importance=benefit / total_benefit if total_benefit > 0 else 0.0,
        priority=classify_priority(reduction, est.break_even_scans),
        files_before=est.files_before,
        files_after=est.files_after,
        mean_file_size_before=stats.mean_file_size,
        mean_file_size_after=(stats.data_bytes / est.files_after if est.files_after else 0.0),
        delete_files_before=stats.delete_file_count,
        delete_files_after=stats.delete_file_count - est.delete_files_removed,
        scan_cost_reduction=reduction,
        benefit_per_scan=benefit,
        compaction_cost=est.compaction_cost,
        break_even_scans=est.break_even_scans,
        rewrite_bytes=est.rewrite_bytes,
        recommended=bool(verdict and verdict.recommended),
        reasons=tuple(verdict.reasons) if verdict else (),
        skipped_because=verdict.skipped_because if verdict else None,
    )


def rank_stats(
    partitions: Iterable[PartitionStats], config: CompactionConfig | None = None
) -> list[PartitionImpact]:
    """Engine-agnostic core of :func:`rank_partitions`."""
    config = config or CompactionConfig()
    parts = list(partitions)
    plan = recommend(parts, config)
    verdicts = {r.partition: r for r in plan.evaluated}
    # First pass without importance to get the total, then normalise.
    raw = [impact_of(p, config, verdicts.get(p.partition)) for p in parts]
    total = sum(i.benefit_per_scan for i in raw)
    ranked = [impact_of(p, config, verdicts.get(p.partition), total) for p in parts]
    ranked.sort(key=lambda i: (-i.importance, -i.files_removed, i.partition))
    return ranked


def rank_partitions(
    table: Any,
    temperature: float | str | None = None,
    *,
    spark: Any = None,
    config: CompactionConfig | None = None,
    snapshot_id: int | None = None,
    **overrides: Any,
) -> list[PartitionImpact]:
    """Every partition, most important first, with the expected effect of compacting it.

    Accepts the same arguments as :func:`~iceberg_smart_compaction.plan_compaction`.
    ``temperature`` only affects the ``recommended`` / ``reasons`` fields, not the
    impact numbers, which are what *would* happen if you compacted the partition.
    """
    from .api import load_partition_stats

    stats, cfg, _, _ = load_partition_stats(
        table, temperature, spark=spark, config=config, snapshot_id=snapshot_id, **overrides
    )
    return rank_stats(stats, cfg)
