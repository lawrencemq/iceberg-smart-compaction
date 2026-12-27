"""The one function most people need: :func:`plan_compaction`."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from .advisor import recommend
from .config import CompactionConfig, resolve_temperature
from .models import CompactionPlan, FileInfo, PartitionStats


def plan_compaction(
    table: Any,
    temperature: float | str | None = None,
    *,
    spark: Any = None,
    config: CompactionConfig | None = None,
    snapshot_id: int | None = None,
    **overrides: Any,
) -> CompactionPlan:
    """Look at an Iceberg table's metadata and decide which partitions to compact.

    Parameters
    ----------
    table:
        One of:

        * a :class:`pyiceberg.table.Table`;
        * a table name such as ``"my_catalog.db.events"`` together with ``spark=``;
        * an iterable of :class:`~iceberg_smart_compaction.PartitionStats` or
          :class:`~iceberg_smart_compaction.FileInfo` (bring your own metadata).
    temperature:
        ``0.0`` (frugal: only obvious, quick-payback wins) … ``1.0`` (eager:
        compact anything measurably fragmented), or a preset name such as
        ``"conservative"``, ``"balanced"`` or ``"aggressive"``. Default ``0.5``.
    spark:
        A ``SparkSession``, when ``table`` is a name.
    config:
        A full :class:`~iceberg_smart_compaction.CompactionConfig`. Keyword
        ``overrides`` (e.g. ``target_file_size=512 * MB``) are applied on top.
    snapshot_id:
        Analyse the table as of this snapshot instead of the current one.

    Returns
    -------
    CompactionPlan
        Iterable of recommended partitions, best first. ``plan.partitions`` gives
        plain dicts; ``plan.to_spark_sql(...)`` gives runnable statements.
    """
    stats, cfg, table_name, partition_columns = load_partition_stats(
        table, temperature, spark=spark, config=config, snapshot_id=snapshot_id, **overrides
    )
    return recommend(stats, cfg, table_name=table_name, partition_columns=partition_columns)


def load_partition_stats(
    table: Any,
    temperature: float | str | None = None,
    *,
    spark: Any = None,
    config: CompactionConfig | None = None,
    snapshot_id: int | None = None,
    **overrides: Any,
) -> tuple[list[PartitionStats], CompactionConfig, str | None, dict[int, list[Any]]]:
    """Resolve the config and read per-partition stats from any supported source.

    File sizes you haven't set are taken from the table's
    ``write.target-file-size-bytes`` property when it has one (pyiceberg and Spark
    tables; pass ``use_table_properties=False`` to stop that).

    Returns ``(stats, config, table_name, partition_columns)``. The returned config
    holds the resolved file sizes.
    """
    base = config or CompactionConfig()
    if temperature is not None:
        base = base.with_temperature(resolve_temperature(temperature))
    if overrides:
        merged = {**_fields(base), **overrides}
        # A size passed here is explicit, even if it equals the automatic value.
        merged["_auto_sizes"] = tuple(
            (n, v) for n, v in (base._auto_sizes or ()) if n not in overrides)
        base = CompactionConfig(**merged)

    table_name: str | None = None
    partition_columns: dict[int, list[Any]] = {}

    if isinstance(table, str):
        if spark is None:
            raise TypeError(
                "A table name needs a SparkSession: plan_compaction('cat.db.tbl', spark=spark). "
                "For pyiceberg, pass the loaded Table object instead."
            )
        from .sources.spark import (
            partition_fields_from_spark,
            partition_stats_from_spark,
            table_properties_from_spark,
        )

        if base.use_table_properties:
            base = base.with_table_properties(table_properties_from_spark(spark, table))
        stats = partition_stats_from_spark(spark, table, base, snapshot_id)
        table_name = table
        partition_columns = dict(partition_fields_from_spark(spark, table, stats))
    elif _is_pyiceberg_table(table):
        from .sources.pyiceberg import partition_fields, partition_stats_from_pyiceberg

        if base.use_table_properties:
            base = base.with_table_properties(getattr(table, "properties", None))
        stats = partition_stats_from_pyiceberg(table, base, snapshot_id)
        table_name = ".".join(table.name()) if hasattr(table, "name") else None
        partition_columns = dict(partition_fields(table))
    elif isinstance(table, Iterable):
        items = list(table)
        if all(isinstance(i, PartitionStats) for i in items):
            stats = items
        elif all(isinstance(i, FileInfo) for i in items):
            from .sources import partition_stats_from_files

            stats = partition_stats_from_files(items, base)
        else:
            raise TypeError("Iterables must contain only PartitionStats or only FileInfo")
    else:
        raise TypeError(f"Don't know how to read an Iceberg table from {type(table).__name__}")

    return stats, base, table_name, partition_columns


def _fields(cfg: CompactionConfig) -> dict[str, Any]:
    from dataclasses import fields

    return {f.name: getattr(cfg, f.name) for f in fields(cfg)}


def _is_pyiceberg_table(obj: Any) -> bool:
    from .sources.pyiceberg import is_pyiceberg_table

    return is_pyiceberg_table(obj)
