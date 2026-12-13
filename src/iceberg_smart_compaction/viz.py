"""Charts for explaining a plan to humans. Requires ``pip install iceberg-smart-compaction[viz]``.

Every function returns a :class:`matplotlib.figure.Figure`; save it with
``fig.savefig("chart.png", dpi=200, bbox_inches="tight")``. Pass ``note=`` to
stamp a caption (e.g. "Synthetic data") onto the figure so that it travels with
the image.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from .config import PRESETS, CompactionConfig
from .models import GB, MB, CompactionPlan, FileContent, FileInfo
from .ranking import PartitionImpact, Priority

if TYPE_CHECKING:
    from matplotlib.figure import Figure

    from .evaluate import Evaluation

# Palette: categorical slots 1-3 plus neutral inks (validated for CVD as a set of 3).
BLUE = "#257de0"
ORANGE = "#f47230"
AQUA = "#00b894"
INK = "#191919"
INK_2 = "#666666"
GRID = "#e6e6e6"
MUTED = "#b8b8b8"
SURFACE = "#ffffff"
BAND = "#eef5fd"
# Ordinal blue ramp for priority (darkest = most urgent).
PRIORITY_COLORS = {
    Priority.CRITICAL: "#0e3d7e",
    Priority.HIGH: "#1b64be",
    Priority.MEDIUM: "#338ced",
    Priority.LOW: "#84b9f3",
    Priority.NONE: "#d0d0d0",
}


def _plt() -> Any:
    try:
        import matplotlib.pyplot as plt
    except ImportError as e:  # pragma: no cover
        raise ImportError(
            "Charts need matplotlib: pip install 'iceberg-smart-compaction[viz]'"
        ) from e
    return plt


def _style(ax: Any, title: str | None = None) -> None:
    ax.set_facecolor(SURFACE)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(MUTED)
    ax.tick_params(colors=INK_2, labelsize=9)
    ax.xaxis.label.set_color(INK_2)
    ax.yaxis.label.set_color(INK_2)
    ax.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    if title:
        ax.set_title(title, color=INK, fontsize=11, loc="left", pad=10)


def _figure(nrows: int = 1, ncols: int = 1, size: tuple[float, float] = (7.5, 4.5),
            **kw: Any) -> tuple[Any, Any]:
    plt = _plt()
    fig, axes = plt.subplots(nrows, ncols, figsize=size, facecolor=SURFACE, **kw)
    return fig, axes


def _finish(fig: Any, title: str | None, note: str | None) -> Any:
    if title:
        fig.suptitle(title, color=INK, fontsize=13, x=0.01, ha="left", y=0.99)
    if note:
        fig.text(0.01, 0.005, note, color=INK_2, fontsize=8, ha="left", va="bottom")
    fig.tight_layout(rect=(0, 0.03 if note else 0, 1, 0.95 if title else 1))
    return fig


def _preset_name(t: float | None) -> str | None:
    if t is None:
        return None
    for name, v in PRESETS.items():
        if abs(v - t) < 1e-9:
            return name
    return None


def plot_tradeoff(
    evaluations: Sequence[Evaluation],
    baseline: Evaluation | None = None,
    *,
    title: str | None = "Benefit captured vs. compute spent",
    note: str | None = None,
) -> Figure:
    """Each temperature as a point: x = compaction cost, y = query benefit captured.

    Both axes are relative to compacting everything (100 %, 100 %). Points above
    the dashed diagonal buy more benefit per unit of compute than the naive job.
    """
    fig, ax = _figure(size=(7, 5))
    _style(ax)
    xs = [e.relative_cost * 100 for e in evaluations]
    ys = [e.benefit_captured * 100 for e in evaluations]
    ax.plot([0, 100], [0, 100], color=MUTED, linestyle="--", linewidth=1.2, zorder=1)
    ax.text(62, 55, "proportional", color=INK_2, fontsize=8, rotation=38)
    ax.plot(xs, ys, color=BLUE, linewidth=2, zorder=2, label="smart compaction (by temperature)")
    ax.scatter(xs, ys, s=50, color=BLUE, edgecolor=SURFACE, linewidth=2, zorder=3)
    labelled = [(e, x, y) for e, x, y in zip(evaluations, xs, ys, strict=True)
                if _preset_name(e.temperature)]
    last_x = -100.0
    for e, x, y in labelled:
        name = _preset_name(e.temperature)
        is_last = e is labelled[-1][0]
        if not is_last and (x - last_x < 8 or labelled[-1][1] - x < 8):
            continue  # too close to a neighbour's label
        offset, ha = ((-10, 10), "right") if is_last else ((8, -14), "left")
        ax.annotate(f"{name} ({e.temperature:g})", (x, y), xytext=offset, ha=ha,
                    textcoords="offset points", fontsize=8, color=INK)
        last_x = x
    if baseline is not None:
        ax.scatter([baseline.relative_cost * 100], [baseline.benefit_captured * 100], s=70,
                   marker="s", color=ORANGE, edgecolor=SURFACE, linewidth=2, zorder=4,
                   label="compact everything")
    ax.set_xlim(-2, 105)
    ax.set_ylim(-2, 105)
    ax.set_xlabel("Compaction compute (% of compacting everything)")
    ax.set_ylabel("Scan-cost savings captured (% of achievable)")
    ax.legend(frameon=False, loc="lower right", fontsize=9, labelcolor=INK)
    return _finish(fig, title, note)  # type: ignore[no-any-return]


def plot_temperature_sweep(
    evaluations: Sequence[Evaluation],
    *,
    title: str | None = "What temperature changes",
    note: str | None = None,
) -> Figure:
    """Small multiples of the key metrics against temperature (one axis each)."""
    fig, axes = _figure(2, 2, size=(9, 6), sharex=True)
    ts = [e.temperature or 0.0 for e in evaluations]
    panels: list[tuple[str, list[float], str]] = [
        ("Partitions compacted", [e.partitions_compacted for e in evaluations], "{:.0f}"),
        ("Data rewritten (GiB)", [e.rewrite_bytes / GB for e in evaluations], "{:.0f}"),
        ("Table scan cost removed (%)", [e.scan_cost_reduction * 100 for e in evaluations],
         "{:.1f}"),
        ("Full scans to break even", [e.break_even_scans if math.isfinite(e.break_even_scans)
                                      else float("nan") for e in evaluations], "{:.1f}"),
    ]
    for ax, (label, ys, fmt) in zip(axes.flat, panels, strict=True):
        _style(ax, label)
        ax.plot(ts, ys, color=BLUE, linewidth=2)
        ax.scatter(ts, ys, s=30, color=BLUE, edgecolor=SURFACE, linewidth=1.5, zorder=3)
        if ys and not math.isnan(ys[-1]):
            ax.annotate(fmt.format(ys[-1]), (ts[-1], ys[-1]), xytext=(4, 4),
                        textcoords="offset points", fontsize=8, color=INK)
        ax.set_ylim(bottom=0)
    for ax in axes[-1]:
        ax.set_xlabel("temperature  (0 = frugal … 1 = eager)")
    return _finish(fig, title, note)  # type: ignore[no-any-return]


def plot_partition_map(
    plan: CompactionPlan,
    config: CompactionConfig | None = None,
    *,
    title: str | None = "Which partitions get compacted",
    note: str | None = None,
) -> Figure:
    """Every partition as a dot: file count vs. mean file size, highlighted if chosen."""
    config = config or CompactionConfig(temperature=plan.temperature)
    fig, ax = _figure(size=(7.5, 5))
    _style(ax)
    ax.axhspan(config.min_file_size / MB, config.max_file_size / MB, color=BAND, zorder=0)
    ax.text(1.05, config.max_file_size / MB * 0.82, "healthy file sizes", color=INK_2, fontsize=8)
    from .models import Reason

    def bucket(r: Any) -> str:
        if not r.recommended:
            return "left alone"
        if Reason.DELETE_FILES in r.reasons:
            return "compact: delete files"
        return "compact: file layout"

    styles = [("left alone", MUTED, 2), ("compact: file layout", BLUE, 3),
              ("compact: delete files", ORANGE, 4)]
    for label, color, z in styles:
        rs = [r for r in plan.evaluated if bucket(r) == label and r.stats.data_file_count]
        if not rs:
            continue
        ax.scatter([r.stats.data_file_count for r in rs],
                   [max(r.stats.mean_file_size / MB, 0.01) for r in rs],
                   s=[16 + 40 * min(1.0, r.stats.data_bytes / (50 * GB)) for r in rs],
                   color=color, edgecolor=SURFACE, linewidth=0.8, alpha=0.9,
                   label=f"{label} ({len(rs)})", zorder=z)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Data files in partition (log)")
    ax.set_ylabel("Mean file size, MiB (log)")
    ax.legend(frameon=False, loc="upper right", fontsize=9, labelcolor=INK)
    return _finish(fig, title, note)  # type: ignore[no-any-return]


def plot_file_size_histogram(
    before: Sequence[FileInfo],
    after: Sequence[FileInfo],
    config: CompactionConfig | None = None,
    *,
    title: str | None = "Data file sizes, before and after",
    note: str | None = None,
) -> Figure:
    """Distribution of data-file sizes (log bins) before and after the plan."""
    config = config or CompactionConfig()
    fig, ax = _figure(size=(7.5, 4.5))
    _style(ax)
    sizes_b = [f.file_size_in_bytes / MB for f in before if f.content == FileContent.DATA]
    sizes_a = [f.file_size_in_bytes / MB for f in after if f.content == FileContent.DATA]
    lo = max(min(sizes_b + sizes_a, default=0.01), 0.01)
    hi = max(sizes_b + sizes_a, default=1024)
    edges = [10 ** (math.log10(lo) + i * (math.log10(hi) - math.log10(lo)) / 40)
             for i in range(41)]
    ax.axvspan(config.min_file_size / MB, config.max_file_size / MB, color=BAND, zorder=0)
    ax.hist(sizes_b, bins=edges, histtype="step", linewidth=2, color=ORANGE,
            label=f"before ({len(sizes_b):,} files)")
    ax.hist(sizes_a, bins=edges, histtype="step", linewidth=2, color=BLUE,
            label=f"after ({len(sizes_a):,} files)")
    ax.set_xscale("log")
    ax.set_xlabel("File size, MiB (log); shaded = healthy range")
    ax.set_ylabel("Files")
    ax.legend(frameon=False, loc="upper left", fontsize=9, labelcolor=INK)
    return _finish(fig, title, note)  # type: ignore[no-any-return]


def plot_payback(
    evaluations: Sequence[Evaluation],
    *,
    max_scans: float = 30,
    title: str | None = "When does compaction pay for itself?",
    note: str | None = None,
) -> Figure:
    """Net savings (benefit × scans − compaction cost) as the table gets read.

    Up to three evaluations are drawn (e.g. frugal, balanced and compact-everything).
    """
    if len(evaluations) > 3:
        raise ValueError("plot_payback draws at most 3 lines; pick the ones to compare")
    fig, ax = _figure(size=(7.5, 4.5))
    _style(ax)
    colors = [BLUE, AQUA, ORANGE]
    xs = [max_scans * i / 100 for i in range(101)]
    ax.axhline(0, color=MUTED, linewidth=1)
    for e, color in zip(evaluations, colors, strict=False):
        ys = [e.net_savings(x) / GB for x in xs]
        ax.plot(xs, ys, color=color, linewidth=2, label=e.label)
        be = e.break_even_scans
        if math.isfinite(be) and be <= max_scans:
            ax.scatter([be], [0], s=40, color=color, edgecolor=SURFACE, linewidth=1.5, zorder=3)
    ax.set_xlabel("Full table scans after compaction")
    ax.set_ylabel("Net savings (GiB-equivalent)")
    ax.legend(frameon=False, loc="upper left", fontsize=9, labelcolor=INK)
    return _finish(fig, title, note)  # type: ignore[no-any-return]


def plot_partition_importance(
    impacts: Sequence[PartitionImpact],
    *,
    top: int = 15,
    title: str | None = "Where compaction matters most",
    note: str | None = None,
) -> Figure:
    """Horizontal bars: each partition's share of achievable savings, shaded by priority."""
    rows = list(impacts)[:top][::-1]
    fig, ax = _figure(size=(7.5, max(2.5, 0.32 * len(rows) + 1.2)))
    _style(ax)
    ax.grid(True, axis="x", color=GRID)
    ax.grid(False, axis="y")
    labels = [str(i.partition) for i in rows]
    vals = [i.importance * 100 for i in rows]
    ax.barh(labels, vals, color=[PRIORITY_COLORS[i.priority] for i in rows], height=0.7,
            edgecolor=SURFACE, linewidth=1)
    for y, i in enumerate(rows):
        ax.text(i.importance * 100, y, f"  {i.files_before:,}→{i.files_after:,} files",
                va="center", fontsize=8, color=INK_2)
    present = [p for p in Priority if any(i.priority == p for i in rows)]
    from matplotlib.patches import Patch

    ax.legend(handles=[Patch(color=PRIORITY_COLORS[p], label=p.value) for p in present],
              frameon=False, loc="lower right", fontsize=8, labelcolor=INK, title="priority",
              title_fontsize=8)
    ax.set_xlabel("Share of the table's achievable scan-cost savings (%)")
    ax.set_xlim(0, max(vals, default=1) * 1.35)
    ax.tick_params(axis="y", labelsize=8)
    return _finish(fig, title, note)  # type: ignore[no-any-return]
