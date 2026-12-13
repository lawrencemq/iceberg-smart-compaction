"""Synthetic Iceberg tables for testing, benchmarking and demos.

Real tables mix a handful of recognisable partition *archetypes*. This module
generates file listings for each, seeded and reproducible, so you can see what
the advisor does across temperatures without touching a real catalog::

    from iceberg_smart_compaction.simulate import generate_table, DEFAULT_MIX
    files = generate_table(DEFAULT_MIX, seed=7)

Everything here is synthetic. Charts made from it say so.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable, Mapping

from .models import MB, FileContent, FileInfo, PartitionKey

Archetype = Callable[[random.Random, PartitionKey], list[FileInfo]]

_BYTES_PER_RECORD = 200


def _lognormal_bytes(rng: random.Random, median_mb: float, sigma: float,
                     lo_mb: float, hi_mb: float) -> int:
    mb = rng.lognormvariate(math.log(median_mb), sigma)
    return int(min(max(mb, lo_mb), hi_mb) * MB)


def _data(key: PartitionKey, size: int) -> FileInfo:
    return FileInfo(key, size, record_count=max(1, size // _BYTES_PER_RECORD))


def healthy(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """Already compacted: 4-40 files around 256 MiB."""
    return [_data(key, _lognormal_bytes(rng, 256, 0.25, 130, 500))
            for _ in range(rng.randint(4, 40))]


def streaming(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """A streaming sink: hundreds to thousands of tiny files."""
    return [_data(key, _lognormal_bytes(rng, 4, 0.9, 0.05, 64))
            for _ in range(rng.randint(200, 3000))]


def trickle(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """A quiet partition: a few small files. Real, but rarely worth a job."""
    return [_data(key, _lognormal_bytes(rng, 20, 0.8, 0.5, 100))
            for _ in range(rng.randint(2, 6))]


def mixed(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """Compacted once, then late-arriving data piled up small files on top."""
    return healthy(rng, key) + [_data(key, _lognormal_bytes(rng, 8, 1.0, 0.1, 100))
                                for _ in range(rng.randint(20, 400))]


def near_target(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """Files *just* below 128 MiB: technically small, barely worth rewriting."""
    return [_data(key, _lognormal_bytes(rng, 105, 0.12, 80, 127))
            for _ in range(rng.randint(5, 30))]


def cdc(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """Merge-on-read upserts: healthy data files plus accumulating delete files."""
    files = healthy(rng, key)
    for _ in range(rng.randint(5, 120)):
        content = rng.choice([FileContent.POSITION_DELETES, FileContent.EQUALITY_DELETES])
        size = _lognormal_bytes(rng, 2, 1.0, 0.01, 40)
        files.append(FileInfo(key, size, record_count=max(1, size // 40), content=content))
    return files


def single_small(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """One small file: nothing to merge it with."""
    return [_data(key, _lognormal_bytes(rng, 30, 0.8, 0.5, 120))]


def oversized(rng: random.Random, key: PartitionKey) -> list[FileInfo]:
    """A few huge files from a misconfigured writer."""
    return [_data(key, _lognormal_bytes(rng, 1500, 0.4, 600, 6000))
            for _ in range(rng.randint(2, 8))]


ARCHETYPES: dict[str, Archetype] = {
    "healthy": healthy,
    "streaming": streaming,
    "trickle": trickle,
    "mixed": mixed,
    "near_target": near_target,
    "cdc": cdc,
    "single_small": single_small,
    "oversized": oversized,
}

DEFAULT_MIX: dict[str, int] = {
    "healthy": 120,
    "streaming": 12,
    "trickle": 60,
    "mixed": 30,
    "near_target": 25,
    "cdc": 15,
    "single_small": 30,
    "oversized": 8,
}
"""A plausible daily-partitioned table: mostly fine, with a long tail of problems."""


def generate_table(
    mix: Mapping[str, int] | None = None,
    seed: int = 0,
    partition_field: str = "day",
) -> list[FileInfo]:
    """Generate a synthetic file listing.

    ``mix`` maps archetype name → number of partitions. Partitions are labelled
    ``<archetype>-<n>`` so that you can tell, after the fact, what each one was.
    """
    rng = random.Random(seed)
    files: list[FileInfo] = []
    for name, count in (mix or DEFAULT_MIX).items():
        try:
            make = ARCHETYPES[name]
        except KeyError:
            raise ValueError(f"unknown archetype {name!r}; choose from {sorted(ARCHETYPES)}")\
                from None
        for i in range(count):
            key = PartitionKey(((partition_field, f"{name}-{i:03d}"),))
            files.extend(make(rng, key))
    return files


def archetype_of(key: PartitionKey) -> str:
    """Recover the archetype from a synthetic partition key."""
    value = str(key.values[0][1]) if key.values else ""
    return value.rsplit("-", 1)[0]
