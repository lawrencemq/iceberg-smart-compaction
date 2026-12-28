"""MkDocs hooks: build the home page and changelog from the repository's own files.

The README and CHANGELOG stay the single source of truth. The site's ``index.md`` and
``changelog.md`` are generated from them, with links rewritten for the site's layout.
"""

from __future__ import annotations

import re
from pathlib import Path

from mkdocs.structure.files import File, Files
from mkdocs.structure.pages import Page

ROOT = Path(__file__).resolve().parent.parent
GITHUB = "https://github.com/lawrencemq/iceberg-smart-compaction/blob/main/"

# README paths are relative to the repo root; site pages live under docs/.
_DOCS_LINK = re.compile(r'(\]\(|src=")docs/')
# Other repo files (LICENSE, CONTRIBUTING.md, ...) aren't on the site: link to GitHub.
_REPO_LINK = re.compile(r'(\]\()(?!https?://|#|docs/)([^)]+)\)')


def readme_as_index(text: str) -> str:
    # Order matters: send non-docs repo files to GitHub first, then strip "docs/".
    text = _REPO_LINK.sub(lambda m: f"{m.group(1)}{GITHUB}{m.group(2)})", text)
    text = _DOCS_LINK.sub(r"\1", text)
    # The site has its own navigation; the README's table of contents is redundant.
    text = re.sub(r"\n## Contents\n.*?(?=\n## )", "\n", text, count=1, flags=re.S)
    return text


def on_files(files: Files, config) -> Files:
    generated = {
        "index.md": readme_as_index((ROOT / "README.md").read_text(encoding="utf-8")),
        "changelog.md": (ROOT / "CHANGELOG.md").read_text(encoding="utf-8"),
    }
    for name, content in generated.items():
        existing = files.get_file_from_path(name)
        if existing is not None:
            files.remove(existing)
        files.append(File.generated(config, name, content=content))
    return files


# What each page shows in search results: the <title> and the meta description.
# Kept here rather than as front matter, which GitHub would render as a table.
PAGE_META: dict[str, tuple[str, str]] = {
    "index.md": (
        "Decide which Apache Iceberg partitions to compact",
        "Python library that reads Iceberg metadata and picks the partitions worth "
        "compacting, weighing small and delete files against rewrite cost.",
    ),
    "how-it-works.md": (
        "How it decides which Iceberg partitions to compact",
        "Small-file, delete-file and fragmentation-outlier triggers, the robust z-score "
        "test, the cost gate and compaction budgets.",
    ),
    "cost-model.md": (
        "Iceberg compaction cost model: rewrite cost vs. query savings",
        "How the cost of an Iceberg rewrite is weighed against scan-time savings from "
        "fewer, larger files, and how break-even is computed.",
    ),
    "configuration.md": (
        "Configuration: temperature, file sizes and budgets",
        "Every option: the temperature knob, target file size from "
        "write.target-file-size-bytes, thresholds, cost factors and budgets.",
    ),
    "integrations.md": (
        "Using it with pyiceberg, Spark and rewrite_data_files",
        "Plan Iceberg compaction from pyiceberg or PySpark, generate Spark "
        "rewrite_data_files SQL, and run it from a scheduler.",
    ),
    "measuring.md": (
        "Measuring compaction: benchmarks, sweeps and charts",
        "Compare a compaction plan with compacting everything, sweep temperature, "
        "simulate Iceberg tables and chart file sizes and payback.",
    ),
    "api.md": (
        "API reference",
        "Public functions and classes: plan_compaction, rank_partitions, "
        "CompactionConfig, CompactionPlan, and the pyiceberg and Spark sources.",
    ),
    "changelog.md": (
        "Changelog",
        "Release history of iceberg-smart-compaction, a Python library that decides "
        "which Apache Iceberg partitions to compact.",
    ),
}


def on_page_markdown(markdown: str, page: Page, config, files: Files) -> str:
    meta = PAGE_META.get(page.file.src_uri)
    if meta is not None:
        title, description = meta
        page.meta.setdefault("title", title)
        page.meta.setdefault("description", description)
    return markdown
