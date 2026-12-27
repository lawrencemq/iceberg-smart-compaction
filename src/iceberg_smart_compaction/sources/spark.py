"""Read partition statistics through Spark.

The aggregation runs *inside Spark* against Iceberg's ``<table>.files``
metadata table, so only one small row per partition comes back to the driver,
which matters for tables with millions of files.
"""

from __future__ import annotations

import re
from typing import Any

from ..config import CompactionConfig
from ..models import FileContent, PartitionKey, PartitionStats
from ..sql import PartitionField

# Iceberg's default partition field names, by transform.
_SUFFIX = {"year": "_year", "month": "_month", "day": "_day", "hour": "_hour",
           "bucket": "_bucket", "truncate": "_trunc", "void": "_null"}


def is_spark_session(obj: Any) -> bool:
    return type(obj).__name__ == "SparkSession" and hasattr(obj, "sql")


def files_dataframe(spark: Any, table: str, snapshot_id: int | None = None) -> Any:
    """``<table>.files``, optionally as of a snapshot."""
    sql = f"SELECT * FROM {table}.files"
    if snapshot_id is not None:
        sql += f" VERSION AS OF {int(snapshot_id)}"
    return spark.sql(sql)


def aggregate_files_dataframe(files_df: Any, config: CompactionConfig) -> list[PartitionStats]:
    """Aggregate a DataFrame shaped like the ``files`` metadata table, in Spark."""
    from pyspark.sql import functions as F

    size = F.col("file_size_in_bytes").cast("long")
    is_data = F.col("content") == FileContent.DATA.value
    small = is_data & (size < config.min_file_size)
    large = is_data & (size > config.max_file_size)

    def s(cond: Any, val: Any = None) -> Any:
        return F.sum(F.when(cond, F.lit(1) if val is None else val).otherwise(0))

    has_partition = "partition" in files_df.columns
    keys = [F.col("spec_id")] + ([F.col("partition")] if has_partition else [])
    rows = files_df.groupBy(*keys).agg(
        s(is_data).alias("data_file_count"),
        s(is_data, size).alias("data_bytes"),
        s(is_data, size.cast("double") * size.cast("double")).alias("data_bytes_sq"),
        s(is_data, F.col("record_count")).alias("record_count"),
        s(small).alias("small_file_count"),
        s(small, size).alias("small_file_bytes"),
        s(large).alias("large_file_count"),
        s(large, size).alias("large_file_bytes"),
        s(F.col("content") == FileContent.POSITION_DELETES.value).alias(
            "position_delete_file_count"),
        s(F.col("content") == FileContent.EQUALITY_DELETES.value).alias(
            "equality_delete_file_count"),
        s(~is_data, size).alias("delete_bytes"),
        s(~is_data, F.col("record_count")).alias("delete_record_count"),
    ).collect()

    out = []
    for row in rows:
        d = row.asDict(recursive=False)
        part = d.pop("partition", None)
        spec_id = int(d.pop("spec_id"))
        values = tuple(part.asDict(recursive=False).items()) if part is not None else ()
        out.append(PartitionStats(partition=PartitionKey(values, spec_id),
                                  **{k: (v or 0) for k, v in d.items()}))
    return sorted(out, key=lambda p: p.partition)


def partition_stats_from_spark(
    spark: Any,
    table: str,
    config: CompactionConfig | None = None,
    snapshot_id: int | None = None,
) -> list[PartitionStats]:
    """Per-partition stats for ``table`` (e.g. ``"my_catalog.db.events"``)."""
    config = config or CompactionConfig()
    return aggregate_files_dataframe(files_dataframe(spark, table, snapshot_id), config)


def table_properties_from_spark(spark: Any, table: str) -> dict[str, str]:
    """The table's properties, from ``SHOW TBLPROPERTIES`` (empty if unavailable)."""
    try:
        rows = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    except Exception:  # pragma: no cover - depends on catalog
        return {}
    return {str(r[0]): str(r[1]) for r in rows}


def parse_describe_partitioning(rows: list[tuple[str, str]]) -> list[str]:
    """Extract transforms (``days(ts)``, ``region``…) from ``DESCRIBE TABLE`` rows."""
    out, in_section = [], False
    for col_name, data_type in rows:
        name = (col_name or "").strip()
        if name == "# Partitioning":
            in_section = True
            continue
        if in_section:
            if not name or name.startswith("#"):
                break
            if re.fullmatch(r"Part \d+", name):
                out.append((data_type or "").strip())
            elif name == "Not partitioned":
                break
    return out


def match_partition_fields(names: list[str], transforms: list[str]) -> list[PartitionField]:
    """Pair partition field names (from ``files.partition``) with transforms.

    Iceberg names partition fields ``<column>`` (identity) or
    ``<column>_<suffix>`` by default; anything unmatched is assumed identity.
    """
    parsed = []
    for i, text in enumerate(transforms):
        try:
            parsed.append(PartitionField.parse_spark(f"__{i}", text))
        except ValueError:
            continue
    out = []
    for name in names:
        match = None
        for pf in parsed:
            kind = pf.transform.split("[")[0]
            expected = pf.source_column if kind == "identity" else pf.source_column + _SUFFIX[kind]
            if expected == name:
                match = PartitionField(name, pf.source_column, pf.transform)
                break
        out.append(match or PartitionField(name, name, "identity"))
    return out


def partition_fields_from_spark(
    spark: Any, table: str, stats: list[PartitionStats]
) -> dict[int, list[PartitionField]]:
    """Best-effort spec description for ``WHERE`` generation."""
    try:
        rows = [(r[0], r[1]) for r in spark.sql(f"DESCRIBE TABLE {table}").collect()]
    except Exception:  # pragma: no cover - depends on catalog
        rows = []
    transforms = parse_describe_partitioning(rows)
    out: dict[int, list[PartitionField]] = {}
    for s in stats:
        if s.partition.spec_id not in out:
            names = [k for k, _ in s.partition.values]
            out[s.partition.spec_id] = match_partition_fields(names, transforms)
    return out
