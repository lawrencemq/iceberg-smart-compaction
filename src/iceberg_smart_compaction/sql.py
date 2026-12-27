"""Turn recommended partitions into Spark SQL you can run.

Iceberg's ``rewrite_data_files`` procedure takes a ``where`` predicate on
**source columns**, not on partition fields. For identity partitions those are
the same thing; for transforms (``day(ts)``, ``bucket(16, id)``…) we translate
the partition value back into an equivalent predicate on the source column.

Bucket transforms cannot be expressed: Iceberg's ``where`` parser rejects
``system.bucket()``. A bucket field therefore doesn't narrow the predicate, and
statements that end up identical are merged.

Time transforms produce half-open ranges such as
``ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'``.
Iceberg derives day/hour partitions from timestamps in UTC, so run the
statements with ``spark.sql.session.timeZone=UTC``.
"""

from __future__ import annotations

import datetime as dt
import decimal
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .models import PartitionKey

if TYPE_CHECKING:
    from .config import CompactionConfig
    from .models import CompactionPlan

EPOCH_DATE = dt.date(1970, 1, 1)
EPOCH_TS = dt.datetime(1970, 1, 1)


@dataclass(frozen=True)
class PartitionField:
    """One field of a partition spec: its name, source column and transform.

    ``transform`` uses Iceberg's own spelling: ``identity``, ``year``, ``month``,
    ``day``, ``hour``, ``bucket[16]``, ``truncate[4]`` or ``void``.
    """

    name: str
    source_column: str
    transform: str = "identity"

    @classmethod
    def parse_spark(cls, name: str, spark_transform: str) -> PartitionField:
        """Parse Spark's ``DESCRIBE TABLE`` partitioning text, e.g. ``days(ts)``."""
        text = spark_transform.strip()
        m = re.fullmatch(r"(\w+)\((.*)\)", text)
        if not m:
            return cls(name=name, source_column=_unquote(text), transform="identity")
        fn, args = m.group(1).lower(), [a.strip() for a in m.group(2).split(",")]
        simple = {"years": "year", "months": "month", "days": "day", "hours": "hour",
                  "year": "year", "month": "month", "day": "day", "hour": "hour",
                  "date": "day", "date_hour": "hour", "void": "void", "identity": "identity"}
        if fn in simple and len(args) == 1:
            return cls(name, _unquote(args[0]), simple[fn])
        if fn == "bucket" and len(args) == 2:
            return cls(name, _unquote(args[1]), f"bucket[{int(args[0])}]")
        if fn == "truncate" and len(args) == 2:
            # Spark prints truncate(col, width); older versions truncate(width, col).
            a, b = args
            col, width = (a, b) if b.isdigit() else (b, a)
            return cls(name, _unquote(col), f"truncate[{int(width)}]")
        raise ValueError(f"Unrecognised partition transform: {spark_transform!r}")


def _unquote(identifier: str) -> str:
    return identifier.strip().strip("`")


def quote_identifier(name: str) -> str:
    """Backtick-quote each dotted part of a column name if it needs it."""
    parts = name.split(".")
    return ".".join(p if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", p)
                    else "`" + p.replace("`", "``") + "`" for p in parts)


def sql_literal(value: Any) -> str:
    """Render a Python value as a Spark SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, decimal.Decimal)):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return f"CAST('{value}' AS DOUBLE)"
        return repr(value)
    if isinstance(value, dt.datetime):
        return f"TIMESTAMP '{value.replace(tzinfo=None).isoformat(sep=' ')}'"
    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, dt.time):
        return f"'{value.isoformat()}'"
    if isinstance(value, (bytes, bytearray)):
        return f"X'{bytes(value).hex().upper()}'"
    if isinstance(value, uuid.UUID):
        value = str(value)
    s = str(value).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{s}'"


def _ts(value: dt.datetime) -> str:
    return f"TIMESTAMP '{value.isoformat(sep=' ')}'"


def _range(col: str, lo: dt.datetime, hi: dt.datetime) -> str:
    return f"{col} >= {_ts(lo)} AND {col} < {_ts(hi)}"


def _add_months(year: int, month: int, n: int) -> tuple[int, int]:
    total = year * 12 + (month - 1) + n
    return total // 12, total % 12 + 1


def field_predicate(field: PartitionField, value: Any) -> str | None:
    """Predicate on ``field.source_column`` selecting exactly this partition value."""
    col = quote_identifier(field.source_column)
    t = field.transform.lower()
    if t == "void":
        return None
    if value is None:
        return f"{col} IS NULL"
    if t == "identity":
        return f"{col} = {sql_literal(value)}"

    if t == "year":
        y = value.year if isinstance(value, (dt.date, dt.datetime)) else 1970 + int(value)
        return _range(col, dt.datetime(y, 1, 1), dt.datetime(y + 1, 1, 1))
    if t == "month":
        if isinstance(value, (dt.date, dt.datetime)):
            y, m = value.year, value.month
        elif isinstance(value, str):  # "2024-03"
            y, m = (int(x) for x in value.split("-")[:2])
        else:
            y, m = _add_months(1970, 1, int(value))
        ny, nm = _add_months(y, m, 1)
        return _range(col, dt.datetime(y, m, 1), dt.datetime(ny, nm, 1))
    if t == "day":
        if isinstance(value, dt.datetime):
            d = value.date()
        elif isinstance(value, dt.date):
            d = value
        elif isinstance(value, str):
            d = dt.date.fromisoformat(value)
        else:
            d = EPOCH_DATE + dt.timedelta(days=int(value))
        lo = dt.datetime(d.year, d.month, d.day)
        return _range(col, lo, lo + dt.timedelta(days=1))
    if t == "hour":
        if isinstance(value, dt.datetime):
            lo = value.replace(minute=0, second=0, microsecond=0, tzinfo=None)
        else:
            lo = EPOCH_TS + dt.timedelta(hours=int(value))
        return _range(col, lo, lo + dt.timedelta(hours=1))

    tm = re.fullmatch(r"(bucket|truncate)\[(\d+)\]", t)
    if tm and tm.group(1) == "bucket":
        # rewrite_data_files can't filter on a bucket (Iceberg <= 1.10 rejects
        # system.bucket() in `where`), so this field doesn't narrow the rewrite:
        # every bucket matching the other fields is included.
        return None
    if tm and tm.group(1) == "truncate":
        width = int(tm.group(2))
        if isinstance(value, str):
            if len(value) < width:  # shorter than the width: the value is the whole string
                return f"{col} = {sql_literal(value)}"
            escaped = value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            return f"{col} LIKE {sql_literal(escaped + '%')}"
        if isinstance(value, (bytes, bytearray)):
            raise ValueError("truncate on binary columns cannot be expressed as a predicate")
        if isinstance(value, decimal.Decimal):
            exp = value.as_tuple().exponent
            step = decimal.Decimal(width).scaleb(exp if isinstance(exp, int) else 0)
            return f"{col} >= {value} AND {col} < {value + step}"
        return f"{col} >= {int(value)} AND {col} < {int(value) + width}"
    raise ValueError(f"Unsupported partition transform: {field.transform!r}")


def where_clause(key: PartitionKey, fields: Sequence[PartitionField] | None = None) -> str:
    """``WHERE`` predicate (without the keyword) for one partition.

    ``fields`` describes the partition spec; if omitted every field is assumed to
    be an identity partition on a column of the same name. An unpartitioned key
    yields ``""`` (meaning: the whole table).
    """
    by_name = {f.name: f for f in (fields or [])}
    preds = []
    for name, value in key.values:
        f = by_name.get(name, PartitionField(name=name, source_column=name))
        p = field_predicate(f, value)
        if p:
            preds.append(p if " AND " not in p or len(key.values) == 1 else f"({p})")
    return " AND ".join(preds)


def rewrite_options(config: CompactionConfig | None) -> dict[str, str]:
    """``rewrite_data_files`` options that make Iceberg rewrite what the plan assumed."""
    if config is None:
        return {}
    return {
        "target-file-size-bytes": str(config.target_file_size),
        "min-file-size-bytes": str(config.min_file_size),
        "max-file-size-bytes": str(config.max_file_size),
        "min-input-files": str(config.min_input_files),
    }


def rewrite_data_files_sql(
    plan: CompactionPlan,
    *,
    catalog: str | None = None,
    table: str | None = None,
    options: Mapping[str, str] | None = None,
    include_size_options: bool = True,
) -> list[str]:
    """One ``CALL catalog.system.rewrite_data_files(...)`` per distinct ``WHERE`` predicate.

    With ``include_size_options`` (the default), the plan's target/min/max file sizes and
    ``min_input_files`` are passed as rewrite options, so Iceberg's bin-packing matches
    what the plan assumed rather than Iceberg's own defaults. ``options`` override them.
    """
    table = table or plan.table_name
    if not table:
        raise ValueError("table name is unknown; pass table='db.table'")
    if catalog is None:
        catalog, _, rest = table.partition(".")
        if not rest or "." not in rest:  # "db.tbl": there's no catalog prefix
            raise ValueError("pass catalog='my_catalog' (or a table name like catalog.db.tbl)")
        table = rest
    proc = f"{catalog}.system.rewrite_data_files"
    opts = rewrite_options(plan.config) if include_size_options else {}
    opts.update(options or {})
    # Merge partitions whose predicates collapse to the same text (bucket fields).
    grouped: dict[str, bool] = {}
    for rec, where in zip(plan.recommendations, plan.where_clauses(), strict=True):
        applies_deletes = any(r.value == "delete_files" for r in rec.reasons)
        grouped[where] = grouped.get(where, False) or applies_deletes
    stmts = []
    for where, applies_deletes in grouped.items():
        args = [f"table => {sql_literal(table)}"]
        if where:
            args.append(f"where => {sql_literal(where)}")
        rec_opts = dict(opts)
        if applies_deletes:
            rec_opts.setdefault("delete-file-threshold", "1")
        if rec_opts:
            kv = ", ".join(f"{sql_literal(k)}, {sql_literal(v)}" for k, v in rec_opts.items())
            args.append(f"options => map({kv})")
        stmts.append(f"CALL {proc}({', '.join(args)})")
    return stmts
