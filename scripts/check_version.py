"""Fail unless a release tag matches the package version.

    python scripts/check_version.py v0.2.0            # compares with __about__.py
    python scripts/check_version.py v0.2.0 dist/      # also checks the built files

Used by .github/workflows/publish.yml before anything is uploaded to PyPI.
"""

from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
ABOUT = ROOT / "src" / "iceberg_smart_compaction" / "__about__.py"
DIST_NAME = "iceberg_smart_compaction"


def package_version(about: pathlib.Path = ABOUT) -> str:
    m = re.search(r"""^__version__\s*=\s*["']([^"']+)["']""", about.read_text(), re.MULTILINE)
    if not m:
        raise ValueError(f"no __version__ found in {about}")
    return m.group(1)


def tag_version(tag: str) -> str:
    tag = tag.removeprefix("refs/tags/")
    if not re.fullmatch(r"v\d+(\.\d+)*([a-z0-9.+-]*)", tag):
        raise ValueError(f"tag {tag!r} doesn't look like a version tag (expected e.g. v1.2.3)")
    return tag[1:]


def dist_versions(dist: pathlib.Path) -> dict[str, str]:
    """File name → version for each wheel / sdist in ``dist``."""
    out = {}
    for f in sorted(dist.iterdir()):
        m = re.fullmatch(rf"{DIST_NAME}-([^-]+?)(?:-.+\.whl|\.tar\.gz)", f.name)
        if m:
            out[f.name] = m.group(1)
    if not out:
        raise ValueError(f"no {DIST_NAME} wheel or sdist in {dist}")
    return out


def check(tag: str, dist: pathlib.Path | None = None, about: pathlib.Path = ABOUT) -> list[str]:
    """Return a list of problems (empty means OK)."""
    try:
        expected = tag_version(tag)
    except ValueError as e:
        return [str(e)]
    problems = []
    actual = package_version(about)
    if actual != expected:
        problems.append(f"tag {tag} says {expected} but {about.name} says {actual}; "
                        "bump __version__ (or fix the tag) before releasing")
    if dist is not None:
        try:
            for name, v in dist_versions(dist).items():
                if v != expected:
                    problems.append(f"{name} is version {v}, expected {expected}")
        except ValueError as e:
            problems.append(str(e))
    return problems


def main(argv: list[str]) -> int:
    if not 1 <= len(argv) <= 2:
        print(__doc__, file=sys.stderr)
        return 2
    problems = check(argv[0], pathlib.Path(argv[1]) if len(argv) == 2 else None)
    for p in problems:
        print(f"::error::{p}", file=sys.stderr)
    if not problems:
        print(f"OK: {argv[0]} matches version {package_version()}")
    return 1 if problems else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
