"""Keep the README and docs linking to files that exist, on GitHub and on PyPI."""

import pathlib
import re
import sys

import pytest

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = [ROOT / "README.md", *sorted((ROOT / "docs").glob("*.md"))]
TARGET = re.compile(r'\]\(([^)\s]+)\)|src="([^"]+)"')


def targets(text: str) -> list[str]:
    return [a or b for a, b in TARGET.findall(text)]


@pytest.mark.parametrize("doc", DOCS, ids=lambda p: str(p.relative_to(ROOT)))
def test_relative_links_point_at_files(doc):
    """Relative paths render on GitHub whether the repo is public or private."""
    missing = []
    for t in targets(doc.read_text()):
        if t.startswith(("http://", "https://", "#", "mailto:")):
            continue
        path = (doc.parent / t.split("#")[0]).resolve()
        if not path.exists():
            missing.append(t)
    assert not missing, f"{doc.name} links to missing files: {missing}"


def test_readme_images_are_relative():
    """Absolute raw.githubusercontent.com URLs 404 while the repo is private."""
    text = (ROOT / "README.md").read_text()
    assert "raw.githubusercontent.com" not in text


@pytest.mark.skipif(sys.version_info < (3, 11), reason="tomllib needs Python 3.11")
def test_pypi_readme_has_only_absolute_targets():
    """The package metadata copy (what PyPI shows) must not keep relative paths."""
    import tomllib

    cfg = tomllib.loads((ROOT / "pyproject.toml").read_text())
    hook = cfg["tool"]["hatch"]["metadata"]["hooks"]["fancy-pypi-readme"]
    text = (ROOT / "README.md").read_text()
    for sub in hook["substitutions"]:
        text = re.sub(sub["pattern"], sub["replacement"], text)
    relative = [t for t in targets(text)
                if not t.startswith(("http://", "https://", "#", "mailto:"))]
    assert relative == []
    assert "https://raw.githubusercontent.com/lawrencemq/iceberg-smart-compaction/main/" \
           "docs/images/tradeoff.png" in text
