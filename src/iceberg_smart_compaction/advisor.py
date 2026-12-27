"""The decision engine: given per-partition stats, decide what to compact.

A partition is recommended when it passes **a trigger** and **the cost gate**:

Triggers (any one is enough)
    * ``SMALL_FILES``: at least ``min_small_files`` small files *and* they make
      up at least ``min_small_file_ratio`` of the partition. The obvious case.
    * ``FRAGMENTATION_OUTLIER``: the partition's fragmentation (actual files ÷
      ideal files) is a statistical outlier compared with its siblings (robust
      z-score ≥ ``outlier_zscore``). Catches "this one is much worse than normal"
      even when absolute counts are modest.
    * ``DELETE_FILES``: enough merge-on-read delete files that every read pays
      to apply them.
    * ``LARGE_FILES``: oversized files, only with ``split_large_files=True``.

Cost gate
    The estimated compaction cost must be repaid within ``max_break_even_scans``
    full scans of the partition (see :mod:`iceberg_smart_compaction.cost`).

Finally an optional budget (``max_partitions`` / ``max_rewrite_bytes``) keeps
the highest-scoring partitions.

Every threshold slides with ``temperature``; see :mod:`iceberg_smart_compaction.config`.
"""

from __future__ import annotations

import math
import statistics
from collections.abc import Iterable, Sequence

from .config import CompactionConfig
from .cost import RewriteEstimate, estimate_rewrite
from .models import CompactionPlan, PartitionRecommendation, PartitionStats, Reason

_MAD_TO_SIGMA = 1.4826  # MAD → σ for normally distributed data
_MEANAD_TO_SIGMA = 1.2533  # mean absolute deviation → σ


def robust_zscores(values: Sequence[float]) -> list[float]:
    """Median/MAD z-scores, robust to the very outliers we're trying to find.

    Falls back to mean absolute deviation when more than half the values are
    identical (MAD = 0), and returns zeros when every value is the same.
    """
    if len(values) < 3:
        return [0.0] * len(values)
    med = statistics.median(values)
    deviations = [abs(v - med) for v in values]
    scale = statistics.median(deviations) * _MAD_TO_SIGMA
    if scale <= 0:
        scale = statistics.fmean(deviations) * _MEANAD_TO_SIGMA
    if scale <= 0:
        return [0.0] * len(values)
    return [(v - med) / scale for v in values]


def fragmentation_zscores(
    partitions: Sequence[PartitionStats], config: CompactionConfig
) -> list[float]:
    """Robust z-score of log(fragmentation) for each partition (0 when no data)."""
    idx, logs = [], []
    for i, p in enumerate(partitions):
        frag = p.fragmentation(config.target_file_size)
        if frag > 0:
            idx.append(i)
            logs.append(math.log(frag))
    out = [0.0] * len(partitions)
    for i, z in zip(idx, robust_zscores(logs), strict=True):
        out[i] = z
    return out


def evaluate_partition(
    stats: PartitionStats, config: CompactionConfig, zscore: float = 0.0
) -> PartitionRecommendation:
    """Apply triggers and the cost gate to a single partition."""
    reasons: list[Reason] = []

    min_small = config.threshold("min_small_files")
    min_ratio = config.threshold("min_small_file_ratio")
    if stats.small_file_count >= min_small and stats.small_file_ratio >= min_ratio:
        reasons.append(Reason.SMALL_FILES)

    if (zscore >= config.threshold("outlier_zscore")
            and stats.small_file_count >= config.min_input_files):
        reasons.append(Reason.FRAGMENTATION_OUTLIER)

    deletes = stats.delete_file_count
    if deletes and (deletes >= config.threshold("min_delete_files")
                    or stats.delete_ratio >= config.threshold("min_delete_ratio")):
        reasons.append(Reason.DELETE_FILES)

    if config.split_large_files and stats.large_file_count:
        reasons.append(Reason.LARGE_FILES)

    def gate(est: RewriteEstimate, applies_deletes: bool) -> str | None:
        if not reasons:
            return "no trigger fired"
        if not applies_deletes and est.rewrite_file_count < config.min_input_files:
            return f"fewer than {config.min_input_files} files to rewrite"
        if Reason.LARGE_FILES in reasons:
            # Splitting is an explicit policy (split_large_files=True): the scan-cost
            # model can't see its benefit (parallelism, memory), so don't gate on it.
            return None
        if est.benefit_per_scan <= 0:
            return "no estimated benefit"
        limit = config.threshold("max_break_even_scans")
        if est.break_even_scans > limit:
            return f"break-even {est.break_even_scans:.1f} scans exceeds {limit:.1f}"
        return None

    large = Reason.LARGE_FILES in reasons
    full = Reason.DELETE_FILES in reasons
    est = estimate_rewrite(stats, config, full_rewrite=full, include_large=large)
    skipped = gate(est, full)
    if skipped and full and len(reasons) > 1:
        # Applying the deletes doesn't pay off yet, but the file layout fix might on its own.
        layout_only = estimate_rewrite(stats, config, full_rewrite=False, include_large=large)
        reasons_wo: list[Reason] = [r for r in reasons if r != Reason.DELETE_FILES]
        if gate(layout_only, False) is None:
            est, skipped, reasons = layout_only, None, reasons_wo

    return PartitionRecommendation(
        stats=stats,
        recommended=skipped is None,
        reasons=reasons,
        score=est.score,
        break_even_scans=est.break_even_scans,
        benefit_per_scan=est.benefit_per_scan,
        compaction_cost=est.compaction_cost,
        rewrite_bytes=est.rewrite_bytes,
        files_before=est.files_before,
        files_after=est.files_after,
        fragmentation_zscore=zscore,
        skipped_because=skipped,
    )


def _apply_budget(
    candidates: list[PartitionRecommendation], config: CompactionConfig
) -> None:
    """Greedy knapsack by score; marks over-budget candidates as skipped (in place)."""
    if config.max_partitions is None and config.max_rewrite_bytes is None:
        return
    taken, used = 0, 0
    for rec in candidates:  # already sorted best first
        over_count = config.max_partitions is not None and taken >= config.max_partitions
        over_bytes = (config.max_rewrite_bytes is not None
                      and used + rec.rewrite_bytes > config.max_rewrite_bytes)
        if over_count or over_bytes:
            rec.recommended = False
            rec.skipped_because = "over budget"
            continue
        taken += 1
        used += rec.rewrite_bytes


def recommend(
    partitions: Iterable[PartitionStats],
    config: CompactionConfig | None = None,
    *,
    table_name: str | None = None,
    partition_columns: dict[int, list[object]] | None = None,
) -> CompactionPlan:
    """Decide which partitions to compact.

    This is the engine-agnostic core. Most users want
    :func:`iceberg_smart_compaction.plan_compaction`, which also reads the table.
    """
    config = config or CompactionConfig()
    parts = list(partitions)
    zs = fragmentation_zscores(parts, config)
    evaluated = [evaluate_partition(p, config, z) for p, z in zip(parts, zs, strict=True)]
    evaluated.sort(key=lambda r: (-r.score, r.partition))

    candidates = [r for r in evaluated if r.recommended]
    _apply_budget(candidates, config)

    return CompactionPlan(
        recommendations=[r for r in candidates if r.recommended],
        evaluated=evaluated,
        temperature=config.temperature,
        table_name=table_name,
        partition_columns=partition_columns or {},
        config=config,
    )
