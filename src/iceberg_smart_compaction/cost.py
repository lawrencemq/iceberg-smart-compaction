"""A deliberately simple, explainable cost model.

All costs are in **byte-equivalents**: the work of scanning one byte is 1.

* **Scan cost** of a partition = bytes read + a fixed overhead per file opened
  (``file_open_cost``, Spark's ``spark.sql.files.openCostInBytes`` defaults to
  4 MiB) + the cost of reading and applying merge-on-read delete files.
* **Compaction cost** = bytes rewritten × ``rewrite_cost_factor`` (read + write)
  + per-file open overhead for every input file (+ applying deletes, if the
  rewrite has to apply them).

The ratio of the two gives *break-even scans*: how many full scans of a
partition it takes before the compaction has paid for itself. See
``docs/cost-model.md`` for the reasoning and caveats.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from .config import CompactionConfig
from .models import PartitionStats


@dataclass(frozen=True)
class RewriteEstimate:
    """The predicted effect of compacting one partition."""

    rewrite_bytes: int
    rewrite_file_count: int
    files_before: int
    files_after: int
    delete_files_removed: int
    scan_cost_before: float
    scan_cost_after: float
    compaction_cost: float

    @property
    def benefit_per_scan(self) -> float:
        return max(0.0, self.scan_cost_before - self.scan_cost_after)

    @property
    def break_even_scans(self) -> float:
        b = self.benefit_per_scan
        return self.compaction_cost / b if b > 0 else math.inf

    @property
    def score(self) -> float:
        """Benefit per unit of compaction cost (the inverse of break-even scans)."""
        if self.compaction_cost <= 0:
            return 0.0
        return self.benefit_per_scan / self.compaction_cost


def scan_cost(
    data_bytes: float,
    data_files: int,
    delete_bytes: float,
    delete_files: int,
    config: CompactionConfig,
) -> float:
    """Byte-equivalent cost of one full scan of a partition."""
    return (
        data_bytes
        + data_files * config.file_open_cost
        + delete_bytes * (1.0 + config.delete_apply_factor)
        + delete_files * config.file_open_cost
    )


def packed_file_count(nbytes: int, target_file_size: int) -> int:
    """Files produced by bin-packing ``nbytes`` into ``target_file_size`` outputs."""
    return math.ceil(nbytes / target_file_size) if nbytes > 0 else 0


def estimate_rewrite(
    stats: PartitionStats,
    config: CompactionConfig,
    *,
    full_rewrite: bool = False,
    include_large: bool = False,
) -> RewriteEstimate:
    """Predict the cost and benefit of compacting ``stats``.

    By default only *small* files are bin-packed (what Iceberg's
    ``rewrite_data_files`` bin-pack strategy does). ``full_rewrite`` rewrites every
    data file and applies all delete files, which is what clearing merge-on-read
    deletes requires. ``include_large`` also splits oversized files.
    """
    target = config.target_file_size
    before = scan_cost(stats.data_bytes, stats.data_file_count, stats.delete_bytes,
                       stats.delete_file_count, config)

    if full_rewrite:
        rewrite_bytes = stats.data_bytes
        rewrite_files = stats.data_file_count
        files_after = packed_file_count(stats.data_bytes, target)
        deletes_removed = stats.delete_file_count
        delete_work = scan_cost(0, 0, stats.delete_bytes, stats.delete_file_count, config)
        remaining_delete_bytes, remaining_delete_files = 0, 0
    else:
        rewrite_bytes = stats.small_file_bytes
        rewrite_files = stats.small_file_count
        files_after = (stats.data_file_count - stats.small_file_count
                       + packed_file_count(stats.small_file_bytes, target))
        if include_large and stats.large_file_count:
            rewrite_bytes += stats.large_file_bytes
            rewrite_files += stats.large_file_count
            files_after += (packed_file_count(stats.large_file_bytes, target)
                            - stats.large_file_count)
        deletes_removed = 0
        delete_work = 0.0
        remaining_delete_bytes = stats.delete_bytes
        remaining_delete_files = stats.delete_file_count

    after = scan_cost(stats.data_bytes, files_after, remaining_delete_bytes,
                      remaining_delete_files, config)
    cost = (rewrite_bytes * config.rewrite_cost_factor
            + rewrite_files * config.file_open_cost
            + delete_work)
    return RewriteEstimate(
        rewrite_bytes=rewrite_bytes,
        rewrite_file_count=rewrite_files,
        files_before=stats.data_file_count,
        files_after=files_after,
        delete_files_removed=deletes_removed,
        scan_cost_before=before,
        scan_cost_after=after,
        compaction_cost=cost,
    )
