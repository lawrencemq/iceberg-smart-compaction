"""Measure a plan: what it costs, what it buys, and how it compares.

The two reference points are:

* **do nothing**: zero compaction cost, zero benefit;
* **compact everything**: rewrite every partition that has anything at all
  to merge (the naive cron job). This sets the maximum achievable benefit
  *and* the maximum cost.

A good plan captures most of the achievable benefit for a fraction of the cost.
:func:`sweep` evaluates a range of temperatures so you can pick yours.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass, replace
from typing import Any

from .advisor import recommend
from .config import CompactionConfig
from .cost import estimate_rewrite, packed_file_count, scan_cost
from .models import CompactionPlan, FileContent, FileInfo, PartitionStats, Reason


@dataclass(frozen=True)
class Evaluation:
    """Table-level outcome of applying a plan."""

    label: str
    temperature: float | None
    partitions_total: int
    partitions_compacted: int
    data_files_before: int
    data_files_after: int
    delete_files_before: int
    delete_files_after: int
    rewrite_bytes: int
    compaction_cost: float
    scan_cost_before: float
    scan_cost_after: float
    max_benefit: float
    max_compaction_cost: float

    @property
    def benefit_per_scan(self) -> float:
        return self.scan_cost_before - self.scan_cost_after

    @property
    def scan_cost_reduction(self) -> float:
        """Fraction of full-table scan cost removed (0-1)."""
        return self.benefit_per_scan / self.scan_cost_before if self.scan_cost_before else 0.0

    @property
    def benefit_captured(self) -> float:
        """Fraction of the *achievable* scan-cost reduction this plan captures (0-1)."""
        return self.benefit_per_scan / self.max_benefit if self.max_benefit else 0.0

    @property
    def relative_cost(self) -> float:
        """Compaction cost as a fraction of compacting everything (0-1)."""
        return self.compaction_cost / self.max_compaction_cost if self.max_compaction_cost else 0.0

    @property
    def efficiency(self) -> float:
        """Benefit captured per unit of relative cost (>1 beats compact-everything)."""
        return self.benefit_captured / self.relative_cost if self.relative_cost else 0.0

    @property
    def break_even_scans(self) -> float:
        b = self.benefit_per_scan
        return self.compaction_cost / b if b > 0 else math.inf

    def net_savings(self, scans: float) -> float:
        """Byte-equivalents saved after ``scans`` full table scans, net of compaction."""
        return scans * self.benefit_per_scan - self.compaction_cost

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d.update(
            benefit_per_scan=self.benefit_per_scan,
            scan_cost_reduction=self.scan_cost_reduction,
            benefit_captured=self.benefit_captured,
            relative_cost=self.relative_cost,
            efficiency=self.efficiency,
            break_even_scans=self.break_even_scans if math.isfinite(self.break_even_scans)
            else None,
        )
        return d


def compact_everything_config(base: CompactionConfig | None = None) -> CompactionConfig:
    """A config that recommends every partition with anything to merge (the naive baseline)."""
    return replace(
        base or CompactionConfig(),
        min_small_files=2,
        min_small_file_ratio=0.0,
        outlier_zscore=math.inf,
        max_break_even_scans=math.inf,
        min_delete_files=1,
        min_delete_ratio=0.0,
        max_partitions=None,
        max_rewrite_bytes=None,
    )


def _table_scan_cost(stats: Sequence[PartitionStats], config: CompactionConfig) -> float:
    return sum(scan_cost(s.data_bytes, s.data_file_count, s.delete_bytes,
                         s.delete_file_count, config) for s in stats)


def evaluate_plan(
    stats: Sequence[PartitionStats],
    plan: CompactionPlan,
    config: CompactionConfig,
    *,
    label: str | None = None,
    reference: CompactionPlan | None = None,
) -> Evaluation:
    """Score ``plan`` against ``stats``. ``reference`` defaults to compact-everything."""
    if reference is None:
        reference = recommend(stats, compact_everything_config(config))
    before = _table_scan_cost(stats, config)
    chosen = {r.partition: r for r in plan.recommendations}
    files_after = deletes_after = 0
    for s in stats:
        r = chosen.get(s.partition)
        files_after += r.files_after if r else s.data_file_count
        clears = r is not None and Reason.DELETE_FILES in r.reasons
        deletes_after += 0 if clears else s.delete_file_count
    return Evaluation(
        label=label or f"t={plan.temperature:.2f}",
        temperature=plan.temperature,
        partitions_total=len(stats),
        partitions_compacted=len(plan.recommendations),
        data_files_before=sum(s.data_file_count for s in stats),
        data_files_after=files_after,
        delete_files_before=sum(s.delete_file_count for s in stats),
        delete_files_after=deletes_after,
        rewrite_bytes=plan.total_rewrite_bytes,
        compaction_cost=plan.total_compaction_cost,
        scan_cost_before=before,
        scan_cost_after=before - plan.total_benefit_per_scan,
        max_benefit=reference.total_benefit_per_scan,
        max_compaction_cost=reference.total_compaction_cost,
    )


def sweep(
    stats: Sequence[PartitionStats],
    temperatures: Iterable[float] | None = None,
    config: CompactionConfig | None = None,
) -> list[Evaluation]:
    """Evaluate the advisor at each temperature (default 0.0, 0.1, …, 1.0)."""
    base = config or CompactionConfig()
    temps = list(temperatures) if temperatures is not None else [i / 10 for i in range(11)]
    reference = recommend(stats, compact_everything_config(base))
    return [evaluate_plan(stats, recommend(stats, base.with_temperature(t)), base,
                          reference=reference) for t in temps]


def evaluate_baseline(
    stats: Sequence[PartitionStats], config: CompactionConfig | None = None
) -> Evaluation:
    """The compact-everything baseline, as an :class:`Evaluation`."""
    base = config or CompactionConfig()
    ref = recommend(stats, compact_everything_config(base))
    return replace(evaluate_plan(stats, ref, base, reference=ref, label="compact everything"),
                   temperature=None)


def simulate_files_after(
    files: Sequence[FileInfo], plan: CompactionPlan, config: CompactionConfig
) -> list[FileInfo]:
    """The file listing after running ``plan`` (bin-packing, as the cost model assumes)."""
    chosen = {r.partition: r for r in plan.recommendations}
    by_part: dict[Any, list[FileInfo]] = {}
    for f in files:
        by_part.setdefault(f.partition, []).append(f)
    out: list[FileInfo] = []
    for key, group in by_part.items():
        rec = chosen.get(key)
        if rec is None:
            out.extend(group)
            continue
        full = Reason.DELETE_FILES in rec.reasons
        split = Reason.LARGE_FILES in rec.reasons
        keep: list[FileInfo] = []
        rewrite: list[FileInfo] = []
        for f in group:
            if f.content != FileContent.DATA:
                (rewrite if full else keep).append(f)
            elif (full or f.file_size_in_bytes < config.min_file_size
                  or (split and f.file_size_in_bytes > config.max_file_size)):
                rewrite.append(f)
            else:
                keep.append(f)
        out.extend(keep)
        data_rw = [f for f in rewrite if f.content == FileContent.DATA]
        # Small files and oversized files are packed separately (as estimate_rewrite does).
        groups = ([data_rw] if full else
                  [[f for f in data_rw if f.file_size_in_bytes < config.min_file_size],
                   [f for f in data_rw if f.file_size_in_bytes >= config.min_file_size]])
        for g in groups:
            total = sum(f.file_size_in_bytes for f in g)
            n = packed_file_count(total, config.target_file_size)
            for i in range(n):
                size = total // n + (1 if i < total % n else 0)
                out.append(FileInfo(key, size, record_count=0))
    return out


__all__ = [
    "Evaluation",
    "compact_everything_config",
    "estimate_rewrite",
    "evaluate_baseline",
    "evaluate_plan",
    "simulate_files_after",
    "sweep",
]
