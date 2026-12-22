import importlib.util
import pathlib

import pytest

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "scripts" / "check_version.py"
spec = importlib.util.spec_from_file_location("check_version", SCRIPT)
cv = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cv)


@pytest.fixture
def about(tmp_path):
    p = tmp_path / "__about__.py"
    p.write_text('__version__ = "1.2.3"\n')
    return p


@pytest.fixture
def dist(tmp_path):
    d = tmp_path / "dist"
    d.mkdir()
    (d / "iceberg_smart_compaction-1.2.3-py3-none-any.whl").touch()
    (d / "iceberg_smart_compaction-1.2.3.tar.gz").touch()
    return d


def test_real_package_version_is_readable():
    from iceberg_smart_compaction import __version__

    assert cv.package_version() == __version__


@pytest.mark.parametrize("tag,version", [
    ("v1.2.3", "1.2.3"),
    ("refs/tags/v1.2.3", "1.2.3"),
    ("v0.2.0rc1", "0.2.0rc1"),
    ("v2", "2"),
])
def test_tag_version(tag, version):
    assert cv.tag_version(tag) == version


@pytest.mark.parametrize("tag", ["1.2.3", "release-1", "v", "vx.y"])
def test_bad_tags(tag, about):
    with pytest.raises(ValueError):
        cv.tag_version(tag)
    assert cv.check(tag, about=about)


def test_match(about, dist):
    assert cv.check("v1.2.3", dist, about=about) == []


def test_mismatch_with_about(about):
    (problem,) = cv.check("v1.2.4", about=about)
    assert "1.2.4" in problem and "1.2.3" in problem


def test_mismatch_with_dist(about, dist):
    (dist / "iceberg_smart_compaction-1.2.2-py3-none-any.whl").touch()
    (problem,) = cv.check("v1.2.3", dist, about=about)
    assert "1.2.2" in problem


def test_empty_dist(about, tmp_path):
    (problem,) = cv.check("v1.2.3", tmp_path, about=about)
    assert "no iceberg_smart_compaction" in problem


def test_missing_version(tmp_path):
    p = tmp_path / "__about__.py"
    p.write_text("x = 1\n")
    with pytest.raises(ValueError):
        cv.package_version(p)


def test_main(capsys):
    from iceberg_smart_compaction import __version__

    assert cv.main([f"v{__version__}"]) == 0
    assert "OK" in capsys.readouterr().out
    assert cv.main(["v999.0.0"]) == 1
    assert "::error::" in capsys.readouterr().err
    assert cv.main([]) == 2
