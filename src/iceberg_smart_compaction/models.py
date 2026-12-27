"""Core data model: files, partitions, recommendations and plans.

Everything in here is plain Python (dataclasses), so the decision engine can be
used and tested without pyiceberg, pyarrow or Spark installed.
"""

from __future__ import annotations

import enum
import functools
import json
import math
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .config import CompactionConfig

MB = 1024 * 1024
GB = 1024 * MB


class FileContent(enum.IntEnum):
    """Iceberg ``content`` codes, as they appear in the ``files`` metadata table."""

    DATA = 0
    POSITION_DELETES = 1
    EQUALITY_DELETES = 2


@functools.total_ordering
@dataclass(frozen=True)
class PartitionKey:
    """Identifies one partition of one partition spec.

    ``values`` is an ordered tuple of ``(partition_field_name, value)`` pairs, exactly
    as they appear in the ``partition`` struct of Iceberg's ``files`` metadata table.
    An unpartitioned table has a single key with empty ``values``.
    """

    values: tuple[tuple[str, Any], ...] = ()
    spec_id: int = 0

    @classmethod
    def of(cls, values: Mapping[str, Any] | None = None, spec_id: int = 0) -> PartitionKey:
        return cls(tuple((values or {}).items()), spec_id)

    def as_dict(self) -> dict[str, Any]:
        return dict(self.values)

    @property
    def is_unpartitioned(self) -> bool:
        return not self.values

    def __str__(self) -> str:
        if not self.values:
            return "<unpartitioned>"
        return "/".join(f"{k}={v}" for k, v in self.values)

    # Partition values can mix None, str, dates…; order by their string form.
    def __lt__(self, other: object) -> bool:
        if not isinstance(other, PartitionKey):
            return NotImplemented
        return self._sort_key() < other._sort_key()

    def _sort_key(self) -> tuple[int, tuple[tuple[str, str], ...]]:
        return (self.spec_id, tuple((k, "" if v is None else str(v)) for k, v in self.values))


@dataclass(frozen=True)
class FileInfo:
    """The few facts about a single file that the advisor needs."""

    partition: PartitionKey
    file_size_in_bytes: int
    record_count: int = 0
    content: FileContent = FileContent.DATA
    file_path: str | None = None


@dataclass
class PartitionStats:
    """Aggregated statistics for one partition.

    These are designed to be *aggregatable*: every field is a count or a sum, so a
    Spark job (or a pyarrow ``group_by``) can compute them without ever collecting
    individual file rows on the driver.
    """

    partition: PartitionKey
    data_file_count: int = 0
    data_bytes: int = 0
    data_bytes_sq: float = 0.0  # sum of squared sizes, for std-dev
    record_count: int = 0
    small_file_count: int = 0
    small_file_bytes: int = 0
    large_file_count: int = 0
    large_file_bytes: int = 0
    position_delete_file_count: int = 0
    equality_delete_file_count: int = 0
    delete_bytes: int = 0
    delete_record_count: int = 0

    # ------------------------------------------------------------------ derived
    @property
    def delete_file_count(self) -> int:
        return self.position_delete_file_count + self.equality_delete_file_count

    @property
    def mean_file_size(self) -> float:
        return self.data_bytes / self.data_file_count if self.data_file_count else 0.0

    @property
    def file_size_stddev(self) -> float:
        n = self.data_file_count
        if n < 2:
            return 0.0
        mean = self.data_bytes / n
        var = max(0.0, self.data_bytes_sq / n - mean * mean)
        return math.sqrt(var)

    @property
    def small_file_ratio(self) -> float:
        return self.small_file_count / self.data_file_count if self.data_file_count else 0.0

    @property
    def delete_ratio(self) -> float:
        """Delete bytes relative to data bytes (merge-on-read pressure)."""
        if not self.data_bytes:
            return float(self.delete_file_count > 0)
        return self.delete_bytes / self.data_bytes

    def ideal_file_count(self, target_file_size: int) -> int:
        """How many files this partition would have if perfectly packed."""
        if self.data_bytes <= 0:
            return 0
        return max(1, math.ceil(self.data_bytes / target_file_size))

    def fragmentation(self, target_file_size: int) -> float:
        """Actual data files ÷ ideal data files (1.0 is perfect)."""
        ideal = self.ideal_file_count(target_file_size)
        return self.data_file_count / ideal if ideal else 0.0

    # --------------------------------------------------------------- mutation
    def add_file(self, f: FileInfo, min_file_size: int, max_file_size: int) -> None:
        size = int(f.file_size_in_bytes)
        if f.content == FileContent.DATA:
            self.data_file_count += 1
            self.data_bytes += size
            self.data_bytes_sq += float(size) * float(size)
            self.record_count += int(f.record_count)
            if size < min_file_size:
                self.small_file_count += 1
                self.small_file_bytes += size
            elif size > max_file_size:
                self.large_file_count += 1
                self.large_file_bytes += size
        else:
            if f.content == FileContent.POSITION_DELETES:
                self.position_delete_file_count += 1
            else:
                self.equality_delete_file_count += 1
            self.delete_bytes += size
            self.delete_record_count += int(f.record_count)

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition": self.partition.as_dict(),
            "spec_id": self.partition.spec_id,
            "data_file_count": self.data_file_count,
            "data_bytes": self.data_bytes,
            "record_count": self.record_count,
            "small_file_count": self.small_file_count,
            "small_file_bytes": self.small_file_bytes,
            "large_file_count": self.large_file_count,
            "large_file_bytes": self.large_file_bytes,
            "position_delete_file_count": self.position_delete_file_count,
            "equality_delete_file_count": self.equality_delete_file_count,
            "delete_bytes": self.delete_bytes,
            "mean_file_size": self.mean_file_size,
            "file_size_stddev": self.file_size_stddev,
        }


def aggregate_files(
    files: Iterable[FileInfo], min_file_size: int, max_file_size: int
) -> list[PartitionStats]:
    """Group individual files into per-partition :class:`PartitionStats`."""
    by_key: dict[PartitionKey, PartitionStats] = {}
    for f in files:
        stats = by_key.get(f.partition)
        if stats is None:
            stats = by_key[f.partition] = PartitionStats(partition=f.partition)
        stats.add_file(f, min_file_size, max_file_size)
    return sorted(by_key.values(), key=lambda s: s.partition)


class Reason(str, enum.Enum):
    """Why a partition was (or was not) recommended."""

    SMALL_FILES = "small_files"
    """Lots of files below the minimum healthy size: an obvious candidate."""

    FRAGMENTATION_OUTLIER = "fragmentation_outlier"
    """Statistically more fragmented than its sibling partitions."""

    DELETE_FILES = "delete_files"
    """Accumulated merge-on-read delete files that every read must apply."""

    LARGE_FILES = "large_files"
    """Files above the maximum healthy size (only when ``split_large_files`` is on)."""


@dataclass
class PartitionRecommendation:
    """One partition's verdict, with everything needed to explain it."""

    stats: PartitionStats
    recommended: bool
    reasons: list[Reason]
    score: float
    """Benefit ÷ cost. Higher is better; 1.0 means one full scan repays the compaction."""
    break_even_scans: float
    """How many full scans of this partition it takes to repay the compaction."""
    benefit_per_scan: float
    """Estimated scan cost saved per full scan, in byte-equivalents."""
    compaction_cost: float
    """Estimated compaction cost, in byte-equivalents."""
    rewrite_bytes: int
    files_before: int
    files_after: int
    fragmentation_zscore: float
    skipped_because: str | None = None

    @property
    def partition(self) -> PartitionKey:
        return self.stats.partition

    @property
    def files_removed(self) -> int:
        return self.files_before - self.files_after

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition": self.partition.as_dict(),
            "spec_id": self.partition.spec_id,
            "recommended": self.recommended,
            "reasons": [r.value for r in self.reasons],
            "score": _finite(self.score),
            "break_even_scans": _finite(self.break_even_scans),
            "benefit_per_scan": self.benefit_per_scan,
            "compaction_cost": self.compaction_cost,
            "rewrite_bytes": self.rewrite_bytes,
            "files_before": self.files_before,
            "files_after": self.files_after,
            "fragmentation_zscore": _finite(self.fragmentation_zscore),
            "skipped_because": self.skipped_because,
            "stats": self.stats.to_dict(),
        }


def _finite(x: float) -> float | None:
    return x if math.isfinite(x) else None


@dataclass
class CompactionPlan(Sequence[PartitionRecommendation]):
    """The result of :func:`~iceberg_smart_compaction.plan_compaction`.

    Iterating a plan (or indexing it, or ``len()``) only covers the partitions
    *recommended* for compaction, best first. Every evaluated partition, including
    the ones that were skipped and why, is in :attr:`evaluated`.
    """

    recommendations: list[PartitionRecommendation]
    evaluated: list[PartitionRecommendation]
    temperature: float
    table_name: str | None = None
    partition_columns: Mapping[int, Sequence[Any]] = field(default_factory=dict)
    """spec_id → partition field descriptions, used for ``WHERE`` generation."""
    config: CompactionConfig | None = None
    """The settings the plan was made with, file sizes resolved."""

    # Sequence protocol ------------------------------------------------------
    def __getitem__(self, i: Any) -> Any:
        return self.recommendations[i]

    def __len__(self) -> int:
        return len(self.recommendations)

    def __iter__(self) -> Iterator[PartitionRecommendation]:
        return iter(self.recommendations)

    def __bool__(self) -> bool:
        return bool(self.recommendations)

    # Convenience ------------------------------------------------------------
    @property
    def partitions(self) -> list[dict[str, Any]]:
        """Recommended partitions as plain dicts, best first."""
        return [r.partition.as_dict() for r in self.recommendations]

    @property
    def partition_keys(self) -> list[PartitionKey]:
        return [r.partition for r in self.recommendations]

    @property
    def total_rewrite_bytes(self) -> int:
        return sum(r.rewrite_bytes for r in self.recommendations)

    @property
    def total_files_removed(self) -> int:
        return sum(r.files_removed for r in self.recommendations)

    @property
    def total_compaction_cost(self) -> float:
        return sum(r.compaction_cost for r in self.recommendations)

    @property
    def total_benefit_per_scan(self) -> float:
        return sum(r.benefit_per_scan for r in self.recommendations)

    def summary(self) -> dict[str, Any]:
        sizes: dict[str, Any] = {}
        if self.config is not None:
            sizes = {
                "target_file_size": self.config.target_file_size,
                "min_file_size": self.config.min_file_size,
                "max_file_size": self.config.max_file_size,
                "file_size_source": self.config.file_size_source,
            }
        return {
            "table": self.table_name,
            "temperature": self.temperature,
            **sizes,
            "partitions_evaluated": len(self.evaluated),
            "partitions_recommended": len(self.recommendations),
            "files_before": sum(r.files_before for r in self.recommendations),
            "files_after": sum(r.files_after for r in self.recommendations),
            "rewrite_bytes": self.total_rewrite_bytes,
            "compaction_cost": self.total_compaction_cost,
            "benefit_per_scan": self.total_benefit_per_scan,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "summary": self.summary(),
            "recommendations": [r.to_dict() for r in self.recommendations],
        }

    def to_json(self, **kwargs: Any) -> str:
        kwargs.setdefault("indent", 2)
        kwargs.setdefault("default", str)
        return json.dumps(self.to_dict(), **kwargs)

    def where_clauses(self) -> list[str]:
        """A Spark SQL ``WHERE`` predicate per recommended partition.

        Suitable for the ``where`` argument of Iceberg's ``rewrite_data_files``
        procedure. See :mod:`iceberg_smart_compaction.sql`.
        """
        from .sql import where_clause

        return [where_clause(r.partition, self.partition_columns.get(r.partition.spec_id))
                for r in self.recommendations]

    def to_spark_sql(self, catalog: str | None = None, table: str | None = None,
                     options: Mapping[str, str] | None = None,
                     include_size_options: bool = True) -> list[str]:
        """``CALL <catalog>.system.rewrite_data_files(...)`` statements, one per partition.

        The plan's file sizes and ``min_input_files`` are passed as rewrite options so
        Iceberg rewrites what the plan assumed; ``options`` you give take precedence.

        Partitions whose predicates are identical (bucket fields) share a statement.
        """
        from .sql import rewrite_data_files_sql

        return rewrite_data_files_sql(self, catalog=catalog, table=table, options=options,
                                      include_size_options=include_size_options)

    def __repr__(self) -> str:
        s = self.summary()
        return (f"CompactionPlan(table={s['table']!r}, temperature={s['temperature']:.2f}, "
                f"recommended={s['partitions_recommended']}/{s['partitions_evaluated']}, "
                f"rewrite={s['rewrite_bytes'] / GB:.2f} GiB, "
                f"files {s['files_before']}→{s['files_after']})")
