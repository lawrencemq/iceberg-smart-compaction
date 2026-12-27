import datetime as dt
import decimal
import uuid

import pytest
from conftest import key, stats

from iceberg_smart_compaction import MB, CompactionConfig, PartitionField, PartitionKey, recommend
from iceberg_smart_compaction.sql import (
    field_predicate,
    quote_identifier,
    sql_literal,
    where_clause,
)


@pytest.mark.parametrize("value,expected", [
    (None, "NULL"),
    (True, "true"),
    (False, "false"),
    (42, "42"),
    (1.5, "1.5"),
    (float("nan"), "CAST('nan' AS DOUBLE)"),
    (decimal.Decimal("1.20"), "1.20"),
    ("us", "'us'"),
    ("o'brien", "'o\\'brien'"),
    ("a\\b", "'a\\\\b'"),
    (dt.date(2024, 1, 2), "DATE '2024-01-02'"),
    (dt.datetime(2024, 1, 2, 3, 4, 5), "TIMESTAMP '2024-01-02 03:04:05'"),
    (dt.time(1, 2, 3), "'01:02:03'"),
    (b"\x01\xff", "X'01FF'"),
    (uuid.UUID(int=0), "'00000000-0000-0000-0000-000000000000'"),
])
def test_sql_literal(value, expected):
    assert sql_literal(value) == expected


def test_quote_identifier():
    assert quote_identifier("region") == "region"
    assert quote_identifier("a.b") == "a.b"
    assert quote_identifier("my col") == "`my col`"
    assert quote_identifier("we`ird") == "`we``ird`"


def F(transform, source="ts", name="p"):
    return PartitionField(name, source, transform)


@pytest.mark.parametrize("field,value,expected", [
    (F("identity", "region"), "us", "region = 'us'"),
    (F("identity", "region"), None, "region IS NULL"),
    (F("void"), 1, None),
    (F("day"), dt.date(2024, 1, 31),
     "ts >= TIMESTAMP '2024-01-31 00:00:00' AND ts < TIMESTAMP '2024-02-01 00:00:00'"),
    (F("day"), 0,
     "ts >= TIMESTAMP '1970-01-01 00:00:00' AND ts < TIMESTAMP '1970-01-02 00:00:00'"),
    (F("day"), "2024-02-29",
     "ts >= TIMESTAMP '2024-02-29 00:00:00' AND ts < TIMESTAMP '2024-03-01 00:00:00'"),
    (F("day"), dt.datetime(2024, 1, 1, 5),
     "ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'"),
    (F("month"), 12 * 54 + 11,  # Dec 2024
     "ts >= TIMESTAMP '2024-12-01 00:00:00' AND ts < TIMESTAMP '2025-01-01 00:00:00'"),
    (F("month"), dt.date(2024, 3, 1),
     "ts >= TIMESTAMP '2024-03-01 00:00:00' AND ts < TIMESTAMP '2024-04-01 00:00:00'"),
    (F("month"), "2024-03",
     "ts >= TIMESTAMP '2024-03-01 00:00:00' AND ts < TIMESTAMP '2024-04-01 00:00:00'"),
    (F("year"), 54,
     "ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2025-01-01 00:00:00'"),
    (F("year"), dt.date(2024, 6, 1),
     "ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2025-01-01 00:00:00'"),
    (F("hour"), 24,
     "ts >= TIMESTAMP '1970-01-02 00:00:00' AND ts < TIMESTAMP '1970-01-02 01:00:00'"),
    (F("hour"), dt.datetime(2024, 1, 1, 23, 30),
     "ts >= TIMESTAMP '2024-01-01 23:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'"),
    (F("bucket[16]", "id"), 3, None),
    (F("truncate[10]", "n"), 20, "n >= 20 AND n < 30"),
    (F("truncate[3]", "s"), "abc", "s LIKE 'abc%'"),
    (F("truncate[3]", "s"), "a_%", "s LIKE 'a\\\\_\\\\%%'"),
    (F("truncate[3]", "s"), "ab", "s = 'ab'"),
    (F("truncate[10]", "d"), decimal.Decimal("1.20"), "d >= 1.20 AND d < 1.30"),
])
def test_field_predicate(field, value, expected):
    assert field_predicate(field, value) == expected


def test_unsupported():
    with pytest.raises(ValueError):
        field_predicate(F("zorder"), 1)
    with pytest.raises(ValueError):
        field_predicate(F("truncate[2]", "b"), b"ab")


def test_where_clause_combines_and_parenthesises():
    k = PartitionKey((("region", "us"), ("ts_day", dt.date(2024, 1, 1))))
    fields = [PartitionField("region", "region"), PartitionField("ts_day", "ts", "day")]
    assert where_clause(k, fields) == (
        "region = 'us' AND (ts >= TIMESTAMP '2024-01-01 00:00:00' "
        "AND ts < TIMESTAMP '2024-01-02 00:00:00')")


def test_where_clause_defaults_to_identity():
    assert where_clause(key("2024-01-01", field="dt")) == "dt = '2024-01-01'"


def test_where_clause_unpartitioned():
    assert where_clause(PartitionKey()) == ""


@pytest.mark.parametrize("text,expected", [
    ("region", PartitionField("f", "region", "identity")),
    ("`my col`", PartitionField("f", "my col", "identity")),
    ("days(ts)", PartitionField("f", "ts", "day")),
    ("months(ts)", PartitionField("f", "ts", "month")),
    ("years(ts)", PartitionField("f", "ts", "year")),
    ("hours(ts)", PartitionField("f", "ts", "hour")),
    ("bucket(16, id)", PartitionField("f", "id", "bucket[16]")),
    ("truncate(data, 4)", PartitionField("f", "data", "truncate[4]")),
    ("truncate(4, data)", PartitionField("f", "data", "truncate[4]")),
])
def test_parse_spark(text, expected):
    assert PartitionField.parse_spark("f", text) == expected


def test_parse_spark_unknown():
    with pytest.raises(ValueError):
        PartitionField.parse_spark("f", "zorder(a, b)")


class TestRewriteSql:
    def plan(self, **kw):
        return recommend([stats("2024-01-01", [1] * 500)], CompactionConfig(), **kw)

    def test_basic(self):
        (stmt,) = self.plan(table_name="db.events").to_spark_sql(
            catalog="cat", include_size_options=False)
        assert stmt == ("CALL cat.system.rewrite_data_files(table => 'db.events', "
                        "where => 'day = \\'2024-01-01\\'')")

    def test_size_options_match_the_plan(self):
        (stmt,) = self.plan(table_name="db.events").to_spark_sql(catalog="cat")
        assert stmt.endswith(
            "options => map('target-file-size-bytes', '268435456', "
            "'min-file-size-bytes', '134217728', 'max-file-size-bytes', '536870912', "
            "'min-input-files', '2'))")

    def test_size_options_follow_config(self):
        cfg = CompactionConfig(target_file_size=512 * MB, min_input_files=5)
        plan = recommend([stats("2024-01-01", [1] * 500)], cfg)
        (stmt,) = plan.to_spark_sql("cat", "db.t")
        assert f"'target-file-size-bytes', '{512 * MB}'" in stmt
        assert f"'min-file-size-bytes', '{256 * MB}'" in stmt
        assert f"'max-file-size-bytes', '{1024 * MB}'" in stmt
        assert "'min-input-files', '5'" in stmt

    def test_user_options_override_size_options(self):
        (stmt,) = self.plan().to_spark_sql("cat", "db.t",
                                           options={"min-input-files": "7"})
        assert "'min-input-files', '7'" in stmt
        assert stmt.count("min-input-files") == 1

    def test_no_size_options_without_config(self):
        from iceberg_smart_compaction.sql import rewrite_options

        assert rewrite_options(None) == {}

    def test_catalog_from_table_name(self):
        (stmt,) = self.plan(table_name="cat.db.events").to_spark_sql()
        assert stmt.startswith("CALL cat.system.rewrite_data_files(table => 'db.events'")

    def test_options(self):
        (stmt,) = self.plan().to_spark_sql("cat", "db.t", options={"partial-progress.enabled":
                                                                   "true"},
                                           include_size_options=False)
        assert "options => map('partial-progress.enabled', 'true')" in stmt

    def test_delete_threshold_added_for_delete_reason(self):
        plan = recommend([stats("x", [256] * 4, deletes_mb=[1] * 60)])
        (stmt,) = plan.to_spark_sql("cat", "db.t")
        assert "'delete-file-threshold', '1'" in stmt

    def test_errors(self):
        with pytest.raises(ValueError, match="table name"):
            self.plan().to_spark_sql("cat")
        with pytest.raises(ValueError, match="catalog"):
            self.plan(table_name="db.t").to_spark_sql()

    def test_unpartitioned_omits_where(self):
        plan = recommend([stats(PartitionKey(), [1] * 500)])
        (stmt,) = plan.to_spark_sql("cat", "db.t", include_size_options=False)
        assert "where" not in stmt

    def test_uses_partition_columns(self):
        k = PartitionKey((("ts_day", dt.date(2024, 1, 1)),))
        plan = recommend([stats(k, [1] * 500)],
                         partition_columns={0: [PartitionField("ts_day", "ts", "day")]})
        assert plan.where_clauses() == [
            "ts >= TIMESTAMP '2024-01-01 00:00:00' AND ts < TIMESTAMP '2024-01-02 00:00:00'"]


def test_bucket_partitions_merge_into_one_statement():
    ks = [PartitionKey((("region", "us"), ("id_bucket", b))) for b in range(3)]
    fields = [PartitionField("region", "region"), PartitionField("id_bucket", "id", "bucket[4]")]
    plan = recommend([stats(k, [1] * 300) for k in ks], table_name="db.t",
                     partition_columns={0: fields})
    assert len(plan) == 3
    assert plan.where_clauses() == ["region = 'us'"] * 3
    (stmt,) = plan.to_spark_sql("cat")
    assert "where => 'region = \\'us\\''" in stmt
