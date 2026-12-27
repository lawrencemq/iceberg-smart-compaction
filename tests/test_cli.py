import json

import pytest

from iceberg_smart_compaction import cli


@pytest.fixture
def catalog_table(pyiceberg_table, monkeypatch):
    monkeypatch.setattr(cli, "_load_table", lambda args: pyiceberg_table)
    return pyiceberg_table


def run(capsys, *argv):
    assert cli.main(list(argv)) == 0
    return capsys.readouterr().out


TABLE = ["--catalog", "x", "--table", "db.events"]


def test_version(capsys):
    with pytest.raises(SystemExit):
        cli.main(["--version"])
    assert "iceberg-smart-compaction" in capsys.readouterr().out


def test_plan_table(capsys, catalog_table):
    out = run(capsys, "plan", *TABLE, "-t", "eager")
    assert "partition" in out and "region=us" in out
    assert "temperature 1.00" in out


def test_plan_json(capsys, catalog_table):
    data = json.loads(run(capsys, "plan", *TABLE, "-t", "1.0", "--format", "json"))
    assert data["summary"]["partitions_recommended"] >= 1


def test_plan_sql_and_where(capsys, catalog_table):
    out = run(capsys, "plan", *TABLE, "-t", "1", "--format", "sql", "--spark-catalog", "prod")
    assert out.startswith("CALL prod.system.rewrite_data_files(table => 'db.events'")
    out = run(capsys, "plan", *TABLE, "-t", "1", "--format", "where", "--max-partitions", "1",
              "--max-rewrite-gb", "10", "--target-file-size-mb", "256",
              "--min-file-size-mb", "128", "--max-file-size-mb", "512")
    assert "region = 'us'" in out or "region = 'eu'" in out
    assert len(out.strip().splitlines()) == 1


def test_rank(capsys, catalog_table):
    out = run(capsys, "rank", *TABLE, "--top", "5")
    assert "priority" in out and "importance" in out
    data = json.loads(run(capsys, "rank", *TABLE, "--format", "json", "--all", "--top", "0"))
    assert {"importance", "files_before", "mean_file_size_after"} <= set(data[0])


def test_demo(capsys, tmp_path):
    pytest.importorskip("matplotlib")
    out = run(capsys, "demo", "--out", str(tmp_path), "--seed", "3", "-t", "conservative")
    assert (tmp_path / "tradeoff.png").exists()
    assert "CompactionPlan(" in out


def test_load_table_uses_load_catalog(monkeypatch):
    import pyiceberg.catalog

    seen = {}

    class FakeCatalog:
        def load_table(self, name):
            seen["table"] = name
            return "T"

    def fake_load_catalog(name, **props):
        seen.update(name=name, props=props)
        return FakeCatalog()

    monkeypatch.setattr(pyiceberg.catalog, "load_catalog", fake_load_catalog)
    args = cli.build_parser().parse_args(
        ["plan", "--catalog", "c", "--table", "db.t", "--catalog-property", "uri=x=y"])
    assert cli._load_table(args) == "T"
    assert seen == {"name": "c", "props": {"uri": "x=y"}, "table": "db.t"}


def test_plan_shows_file_size_source(capsys, catalog_table):
    out = run(capsys, "plan", *TABLE, "-t", "eager")
    assert "file sizes: target 256.0 MiB" in out and "(from default)" in out


def test_table_property_and_ignore_flag(capsys, catalog_table):
    with catalog_table.transaction() as tx:
        tx.set_properties({"write.target-file-size-bytes": str(64 * 2**20)})
    assert "target 64.0 MiB" in run(capsys, "plan", *TABLE) and "(from table)" in run(
        capsys, "plan", *TABLE)
    out = run(capsys, "plan", *TABLE, "--ignore-table-properties")
    assert "target 256.0 MiB" in out
    out = run(capsys, "plan", *TABLE, "--target-file-size-mb", "512")
    assert "target 512.0 MiB" in out and "(from config)" in out
