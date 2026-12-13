"""Regenerate the charts in docs/images from a seeded synthetic table.

    python scripts/generate_docs_images.py
"""

from __future__ import annotations

import pathlib

import matplotlib

matplotlib.use("Agg")

from iceberg_smart_compaction import CompactionConfig, aggregate_files, rank_stats, recommend
from iceberg_smart_compaction.evaluate import (
    evaluate_baseline,
    evaluate_plan,
    simulate_files_after,
    sweep,
)
from iceberg_smart_compaction.simulate import DEFAULT_MIX, generate_table
from iceberg_smart_compaction.viz import (
    plot_file_size_histogram,
    plot_partition_importance,
    plot_partition_map,
    plot_payback,
    plot_temperature_sweep,
    plot_tradeoff,
)

OUT = pathlib.Path(__file__).resolve().parent.parent / "docs" / "images"
NOTE = (f"Synthetic table: {sum(DEFAULT_MIX.values())} partitions from "
        "iceberg_smart_compaction.simulate (seed 7). Costs from the default cost model.")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    config = CompactionConfig()
    files = generate_table(DEFAULT_MIX, seed=7)
    stats = aggregate_files(files, config.min_file_size, config.max_file_size)

    evals = sweep(stats, [i / 20 for i in range(21)], config)
    baseline = evaluate_baseline(stats, config)
    balanced = recommend(stats, config.with_temperature("balanced"))
    frugal = recommend(stats, config.with_temperature("frugal"))

    figs = {
        "tradeoff.png": plot_tradeoff(evals, baseline, note=NOTE),
        "temperature_sweep.png": plot_temperature_sweep(evals, note=NOTE),
        "partition_map.png": plot_partition_map(
            balanced, config.with_temperature("balanced"),
            title="Which partitions get compacted (balanced, t=0.5)", note=NOTE),
        "file_sizes.png": plot_file_size_histogram(
            files, simulate_files_after(files, balanced, config), config,
            title="Data file sizes before and after a balanced plan", note=NOTE),
        "payback.png": plot_payback(
            [evaluate_plan(stats, frugal, config, label="frugal (t=0)"),
             evaluate_plan(stats, balanced, config, label="balanced (t=0.5)"),
             baseline], note=NOTE),
        "importance.png": plot_partition_importance(rank_stats(stats, config), note=NOTE),
    }
    for name, fig in figs.items():
        fig.savefig(OUT / name, dpi=160, bbox_inches="tight", facecolor="white")
        print("wrote", OUT / name)


if __name__ == "__main__":
    main()
