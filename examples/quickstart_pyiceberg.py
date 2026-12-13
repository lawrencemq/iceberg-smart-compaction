"""End-to-end example on a throwaway local catalog: no cloud account needed.

    pip install "iceberg-smart-compaction[pyiceberg]" "pyiceberg[sql-sqlite,pyiceberg-core]"
    python examples/quickstart_pyiceberg.py
"""

import datetime as dt
import tempfile

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import DayTransform

from iceberg_smart_compaction import plan_compaction, rank_partitions

warehouse = tempfile.mkdtemp()
catalog = SqlCatalog("local", uri=f"sqlite:///{warehouse}/catalog.db",
                     warehouse=f"file://{warehouse}")
catalog.create_namespace("demo")

schema = pa.schema([("region", pa.string()), ("ts", pa.timestamp("us")), ("v", pa.int64())])
table = catalog.create_table("demo.events", schema=schema)
with table.update_spec() as spec:
    spec.add_identity("region")
    spec.add_field("ts", DayTransform(), "ts_day")


def batch(region: str, day: int) -> pa.Table:
    return pa.table({"region": [region] * 100, "ts": [dt.datetime(2024, 1, day)] * 100,
                     "v": list(range(100))}, schema=schema)


# A "streaming" partition: 40 tiny appends. Two quiet ones.
for _ in range(40):
    table.append(batch("us", 1))
table.append(batch("eu", 1))
table.append(batch("eu", 2))

plan = plan_compaction(table, temperature="balanced")
print(plan, "\n")
for rec in plan:
    print(f"{rec.partition}: {[r.value for r in rec.reasons]}, "
          f"{rec.files_before}→{rec.files_after} files")
print("\nSpark SQL to run it:")
for stmt in plan.to_spark_sql(catalog="my_catalog"):
    print(" ", stmt)

print("\nImpact ranking:")
for i in rank_partitions(table):
    print(f"  {i.partition!s:<32} {i.priority.value:<8} importance {i.importance:6.1%}  "
          f"files {i.files_before}→{i.files_after}")
