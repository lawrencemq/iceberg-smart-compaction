"""The MkDocs hooks that turn the README and CHANGELOG into site pages."""

import importlib.util
import pathlib
import re

import pytest

pytest.importorskip("mkdocs")

ROOT = pathlib.Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("mkdocs_hooks", ROOT / "scripts" / "mkdocs_hooks.py")
hooks = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(hooks)

INDEX = hooks.readme_as_index((ROOT / "README.md").read_text())
SITE_PAGES = {p.name for p in (ROOT / "docs").glob("*.md")} | {"index.md", "changelog.md"}


def targets(text):
    return [a or b for a, b in re.findall(r'\]\(([^)\s]+)\)|src="([^"]+)"', text)]


def test_docs_links_point_at_site_pages():
    assert "](docs/" not in INDEX and 'src="docs/' not in INDEX
    assert "](measuring.md)" in INDEX
    assert 'src="images/tradeoff.png"' in INDEX


def test_every_relative_target_exists_on_the_site():
    for t in targets(INDEX):
        if t.startswith(("http://", "https://", "#")):
            continue
        path = t.split("#")[0]
        assert path in SITE_PAGES or (ROOT / "docs" / path).exists(), t


def test_repo_files_link_to_github():
    assert f"]({hooks.GITHUB}LICENSE)" in INDEX
    assert f"]({hooks.GITHUB}CONTRIBUTING.md)" in INDEX
    assert "]()" not in INDEX


def test_contents_list_removed():
    assert "## Contents" not in INDEX
    assert "## Why" in INDEX and "## Installation" in INDEX


def test_every_page_has_search_metadata():
    nav_pages = set(re.findall(r":\s*([\w-]+\.md)", (ROOT / "mkdocs.yml").read_text()))
    assert nav_pages == SITE_PAGES
    assert set(hooks.PAGE_META) == SITE_PAGES
    for title, description in hooks.PAGE_META.values():
        assert len(title) <= 70, title
        # Google shows about 160 characters of a description.
        assert 50 <= len(description) <= 160, description


def test_google_site_verification_on_home_page(tmp_path):
    from mkdocs.commands.build import build
    from mkdocs.config import load_config

    cfg = load_config(str(ROOT / "mkdocs.yml"), site_dir=str(tmp_path))
    build(cfg)
    head = (tmp_path / "index.html").read_text().split("</head>")[0]
    assert '<meta name="google-site-verification" ' \
           'content="sCzCf_MAh-FtRDKnY9yHQYhjFiBmCiesmXNRixUhJbM"' in head
