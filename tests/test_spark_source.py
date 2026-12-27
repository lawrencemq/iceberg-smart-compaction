import datetime as dt
import os
import shutil

import pytest

from iceberg_smart_compaction import PartitionField
from iceberg_smart_compaction.sources.spark import (
    is_spark_session,
    match_partition_fields,
    parse_describe_partitioning,
)

DESCRIBE = [
    ("region", "string"), ("ts", "timestamp"), ("id", "bigint"), ("", ""),
    ("# Partitioning", ""), ("Part 0", "region"), ("Part 1", "days(ts)"),
    ("Part 2", "bucket(8, id)"), ("", ""), ("# Metadata Columns", ""), ("_spec_id", "int"),
]


def test_parse_describe():
    assert parse_describe_partitioning(DESCRIBE) == ["region", "days(ts)", "bucket(8, id)"]


def test_parse_describe_unpartitioned():
    rows = [("a", "int"), ("# Partitioning", ""), ("Not partitioned", "")]
    assert parse_describe_partitioning(rows) == []
    assert parse_describe_partitioning([("a", "int")]) == []


def test_match_partition_fields():
    out = match_partition_fields(["region", "ts_day", "id_bucket", "mystery"],
                                 ["region", "days(ts)", "bucket(8, id)", "zorder(x)"])
    assert out == [
        PartitionField("region", "region", "identity"),
        PartitionField("ts_day", "ts", "day"),
        PartitionField("id_bucket", "id", "bucket[8]"),
        PartitionField("mystery", "mystery", "identity"),
    ]


def test_is_spark_session():
    class SparkSession:
        def sql(self, q):
            return q

    assert is_spark_session(SparkSession())
    assert not is_spark_session(object())


# ------------------------------------------------------------- real Spark
ICEBERG_PACKAGE = os.environ.get(
    "ISC_ICEBERG_SPARK_PACKAGE", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    if not shutil.which("java") and not os.environ.get("JAVA_HOME"):
        pytest.skip("Java not available")
    if os.environ.get("ISC_SKIP_SPARK"):
        pytest.skip("ISC_SKIP_SPARK set")
    from pyspark.sql import SparkSession

    wh = tmp_path_factory.mktemp("warehouse")
    try:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("isc-tests")
            .config("spark.jars.packages", ICEBERG_PACKAGE)
            .config("spark.sql.extensions",
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.local.type", "hadoop")
            .config("spark.sql.catalog.local.warehouse", str(wh))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        session.sql("SELECT 1").collect()
    except Exception as e:  # pragma: no cover - environment dependent
        pytest.skip(f"could not start Spark with Iceberg: {e}")
    yield session
    session.stop()


@pytest.mark.spark
def test_spark_end_to_end(spark):
    from iceberg_smart_compaction import plan_compaction, rank_partitions
    from iceberg_smart_compaction.sources.spark import partition_stats_from_spark

    spark.sql("DROP TABLE IF EXISTS local.db.events")
    spark.sql("""CREATE TABLE local.db.events (region string, ts timestamp, v bigint)
                 USING iceberg PARTITIONED BY (region, days(ts))
                 TBLPROPERTIES ('write.delete.mode'='merge-on-read')""")
    for i in range(12):
        spark.sql("INSERT INTO local.db.events VALUES "
                  f"('us', TIMESTAMP '2024-01-01 10:00:00', {i})")
    spark.sql("INSERT INTO local.db.events VALUES ('eu', TIMESTAMP '2024-01-02 10:00:00', 1)")

    stats = {str(s.partition): s for s in partition_stats_from_spark(spark, "local.db.events")}
    us = stats["region=us/ts_day=2024-01-01"]
    assert us.data_file_count == 12 and us.small_file_count == 12
    assert us.partition.as_dict()["ts_day"] == dt.date(2024, 1, 1)

    plan = plan_compaction("local.db.events", "eager", spark=spark)
    assert str(plan[0].partition) == "region=us/ts_day=2024-01-01"
    (stmt,) = plan.to_spark_sql()
    spark.sql(stmt).collect()  # the generated SQL must actually run
    after = {str(s.partition): s for s in partition_stats_from_spark(spark, "local.db.events")}
    assert after["region=us/ts_day=2024-01-01"].data_file_count == 1
    assert after["region=eu/ts_day=2024-01-02"].data_file_count == 1

    assert rank_partitions("local.db.events", spark=spark)[0].files_before == 1


@pytest.mark.spark
def test_spark_deletes_and_snapshot(spark):
    from iceberg_smart_compaction import Reason, plan_compaction
    from iceberg_smart_compaction.sources.spark import partition_stats_from_spark

    spark.sql("DROP TABLE IF EXISTS local.db.cdc")
    spark.sql("""CREATE TABLE local.db.cdc (k bigint, v string) USING iceberg
                 PARTITIONED BY (bucket(2, k))
                 TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')""")
    spark.sql("INSERT INTO local.db.cdc SELECT id, 'x' FROM range(1000)")
    snap = spark.sql("SELECT snapshot_id FROM local.db.cdc.snapshots").collect()[0][0]
    for i in range(5):
        spark.sql(f"DELETE FROM local.db.cdc WHERE k = {i * 7}")
    stats = partition_stats_from_spark(spark, "local.db.cdc")
    assert sum(s.delete_file_count for s in stats) >= 1
    old = partition_stats_from_spark(spark, "local.db.cdc", snapshot_id=snap)
    assert sum(s.delete_file_count for s in old) == 0

    plan = plan_compaction("local.db.cdc", "eager", spark=spark)
    assert plan and all(Reason.DELETE_FILES in r.reasons for r in plan)
    stmts = plan.to_spark_sql()
    assert len(stmts) == 1 and "where" not in stmts[0]  # bucket-only spec: whole table
    spark.sql(stmts[0]).collect()
    after = partition_stats_from_spark(spark, "local.db.cdc")
    assert sum(s.delete_file_count for s in after) < sum(s.delete_file_count for s in stats)


@pytest.mark.spark
def test_spark_table_target_file_size(spark):
    from iceberg_smart_compaction import MB, plan_compaction
    from iceberg_smart_compaction.sources.spark import table_properties_from_spark

    spark.sql("DROP TABLE IF EXISTS local.db.sized")
    spark.sql(f"""CREATE TABLE local.db.sized (k bigint) USING iceberg
                  TBLPROPERTIES ('write.target-file-size-bytes'='{64 * MB}')""")
    for i in range(4):
        spark.sql(f"INSERT INTO local.db.sized VALUES ({i})")
    assert table_properties_from_spark(spark, "local.db.sized")[
        "write.target-file-size-bytes"] == str(64 * MB)

    plan = plan_compaction("local.db.sized", "eager", spark=spark)
    assert plan.config.target_file_size == 64 * MB
    assert plan.summary()["file_size_source"] == "table"
    (stmt,) = plan.to_spark_sql()
    assert f"'target-file-size-bytes', '{64 * MB}'" in stmt
    spark.sql(stmt).collect()  # Iceberg accepts the size options

    override = plan_compaction("local.db.sized", spark=spark, target_file_size=128 * MB)
    assert override.config.target_file_size == 128 * MB
