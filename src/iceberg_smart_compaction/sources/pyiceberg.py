"""Read partition statistics from a :class:`pyiceberg.table.Table`.

Uses ``table.inspect.files()``, which only reads table *metadata* (manifests),
never data files, and aggregates it per partition with pyarrow.
"""

from __future__ import annotations

from typing import Any

from ..config import CompactionConfig
from ..models import FileContent, PartitionKey, PartitionStats
from ..sql import PartitionField

_COLUMNS = ["content", "spec_id", "partition", "file_size_in_bytes", "record_count"]


def is_pyiceberg_table(obj: Any) -> bool:
    try:
        from pyiceberg.table import Table
    except ImportError:  # pragma: no cover - exercised only without pyiceberg
        return False
    return isinstance(obj, Table)


def partition_fields(table: Any) -> dict[int, list[PartitionField]]:
    """spec_id → :class:`PartitionField` list, for ``WHERE`` generation."""
    schema = table.schema()
    out: dict[int, list[PartitionField]] = {}
    for spec_id, spec in table.specs().items():
        fields = []
        for pf in spec.fields:
            try:
                source = schema.find_column_name(pf.source_id)
            except ValueError:  # source column dropped since
                source = None
            fields.append(PartitionField(pf.name, source or pf.name, str(pf.transform)))
        out[spec_id] = fields
    return out


def partition_stats_from_pyiceberg(
    table: Any,
    config: CompactionConfig | None = None,
    snapshot_id: int | None = None,
) -> list[PartitionStats]:
    """Aggregate ``table.inspect.files()`` into per-partition :class:`PartitionStats`."""
    import pyarrow as pa
    import pyarrow.compute as pc

    config = config or CompactionConfig()
    files = table.inspect.files(snapshot_id=snapshot_id) if snapshot_id else table.inspect.files()
    if files.num_rows == 0:
        return []
    files = files.select(_COLUMNS)
    return partition_stats_from_arrow(files, config, pa=pa, pc=pc)


def partition_stats_from_arrow(
    files: Any, config: CompactionConfig, *, pa: Any = None, pc: Any = None
) -> list[PartitionStats]:
    """Aggregate an Arrow table shaped like Iceberg's ``files`` metadata table."""
    if pa is None or pc is None:
        import pyarrow
        import pyarrow.compute

        pa, pc = pyarrow, pyarrow.compute

    size = pc.cast(files["file_size_in_bytes"], pa.int64())
    records = pc.cast(files["record_count"], pa.int64())
    content = pc.cast(files["content"], pa.int8())
    zero = pa.scalar(0, pa.int64())
    is_data = pc.equal(content, FileContent.DATA.value)
    is_pos = pc.equal(content, FileContent.POSITION_DELETES.value)
    is_eq = pc.equal(content, FileContent.EQUALITY_DELETES.value)
    small = pc.and_(is_data, pc.less(size, config.min_file_size))
    large = pc.and_(is_data, pc.greater(size, config.max_file_size))
    size_f = pc.cast(size, pa.float64())

    def when(mask: Any, values: Any) -> Any:
        return pc.if_else(mask, values, zero)

    def flag(mask: Any) -> Any:
        return pc.cast(mask, pa.int64())

    cols: dict[str, Any] = {
        "__spec_id": files["spec_id"],
        "data_file_count": flag(is_data),
        "data_bytes": when(is_data, size),
        "data_bytes_sq": pc.if_else(is_data, pc.multiply(size_f, size_f), 0.0),
        "record_count": when(is_data, records),
        "small_file_count": flag(small),
        "small_file_bytes": when(small, size),
        "large_file_count": flag(large),
        "large_file_bytes": when(large, size),
        "position_delete_file_count": flag(is_pos),
        "equality_delete_file_count": flag(is_eq),
        "delete_bytes": when(pc.invert(is_data), size),
        "delete_record_count": when(pc.invert(is_data), records),
    }

    part_names: list[str] = []
    if "partition" in files.column_names:
        part = files["partition"]
        part_type = part.type
        if pa.types.is_struct(part_type) and part_type.num_fields:
            part = part.combine_chunks() if hasattr(part, "combine_chunks") else part
            for i in range(part_type.num_fields):
                name = part_type.field(i).name
                part_names.append(name)
                cols[f"__p{i}"] = part.field(i)

    keyed = pa.table(cols)
    group_keys = ["__spec_id"] + [f"__p{i}" for i in range(len(part_names))]
    metrics = [c for c in cols if not c.startswith("__")]
    agg = keyed.group_by(group_keys, use_threads=False).aggregate([(m, "sum") for m in metrics])

    out = []
    for row in agg.to_pylist():
        key = PartitionKey(
            values=tuple((n, row[f"__p{i}"]) for i, n in enumerate(part_names)),
            spec_id=int(row["__spec_id"]),
        )
        out.append(PartitionStats(partition=key, **{m: row[f"{m}_sum"] or 0 for m in metrics}))
    return sorted(out, key=lambda s: s.partition)
