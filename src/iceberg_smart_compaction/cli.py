"""Command line interface.

    iceberg-smart-compaction plan  --catalog prod --table db.events --temperature balanced
    iceberg-smart-compaction rank  --catalog prod --table db.events --top 20
    iceberg-smart-compaction demo  --out ./charts

``plan`` and ``rank`` load the table with pyiceberg's ``load_catalog`` (configured
via ``~/.pyiceberg.yaml`` or ``PYICEBERG_CATALOG__*`` environment variables).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from typing import Any

from .__about__ import __version__
from .config import CompactionConfig
from .models import GB, MB, CompactionPlan
from .ranking import PartitionImpact


def _human_bytes(n: float) -> str:
    if n >= GB:
        return f"{n / GB:.1f} GiB"
    return f"{n / MB:.1f} MiB"


def _temperature(value: str) -> float | str:
    try:
        return float(value)
    except ValueError:
        return value


def format_plan_table(plan: CompactionPlan) -> str:
    rows: list[tuple[str, ...]] = [("partition", "reasons", "files", "rewrite", "break-even")]
    for r in plan:
        rows.append((
            str(r.partition),
            ",".join(x.value for x in r.reasons),
            f"{r.files_before:,}→{r.files_after:,}",
            _human_bytes(r.rewrite_bytes),
            f"{r.break_even_scans:.1f} scans",
        ))
    s = plan.summary()
    footer = (f"\n{s['partitions_recommended']} of {s['partitions_evaluated']} partitions; "
              f"rewrite {_human_bytes(s['rewrite_bytes'])}; "
              f"files {s['files_before']:,}→{s['files_after']:,} "
              f"(temperature {s['temperature']:.2f})")
    if "target_file_size" in s:
        footer += (f"\nfile sizes: target {_human_bytes(s['target_file_size'])}, small < "
                   f"{_human_bytes(s['min_file_size'])}, large > "
                   f"{_human_bytes(s['max_file_size'])} (from {s['file_size_source']})")
    return _table(rows) + footer


def format_rank_table(impacts: Sequence[PartitionImpact]) -> str:
    rows: list[tuple[str, ...]] = [("partition", "priority", "importance", "files",
                                    "mean size", "scan cost", "recommended")]
    for i in impacts:
        rows.append((
            str(i.partition),
            i.priority.value,
            f"{i.importance * 100:.1f}%",
            f"{i.files_before:,}→{i.files_after:,}",
            f"{_human_bytes(i.mean_file_size_before)}→{_human_bytes(i.mean_file_size_after)}",
            f"-{i.scan_cost_reduction * 100:.0f}%",
            "yes" if i.recommended else "no",
        ))
    return _table(rows)


def _table(rows: Sequence[Sequence[str]]) -> str:
    widths = [max(len(r[c]) for r in rows) for c in range(len(rows[0]))]
    lines = ["  ".join(cell.ljust(w) for cell, w in zip(r, widths, strict=True)).rstrip()
             for r in rows]
    lines.insert(1, "  ".join("-" * w for w in widths))
    return "\n".join(lines)


def _load_table(args: argparse.Namespace) -> Any:
    try:
        from pyiceberg.catalog import load_catalog
    except ImportError:  # pragma: no cover
        sys.exit("pyiceberg is required: pip install 'iceberg-smart-compaction[pyiceberg]'")
    props = dict(kv.split("=", 1) for kv in args.catalog_property or [])
    return load_catalog(args.catalog, **props).load_table(args.table)


def _config(args: argparse.Namespace) -> CompactionConfig:
    kw: dict[str, Any] = {"temperature": _temperature(args.temperature)}
    if args.target_file_size_mb:
        kw["target_file_size"] = int(args.target_file_size_mb * MB)
    if args.min_file_size_mb:
        kw["min_file_size"] = int(args.min_file_size_mb * MB)
    if args.max_file_size_mb:
        kw["max_file_size"] = int(args.max_file_size_mb * MB)
    if getattr(args, "ignore_table_properties", False):
        kw["use_table_properties"] = False
    if getattr(args, "max_partitions", None) is not None:
        kw["max_partitions"] = args.max_partitions
    if getattr(args, "max_rewrite_gb", None) is not None:
        kw["max_rewrite_bytes"] = int(args.max_rewrite_gb * GB)
    return CompactionConfig(**kw)


def _cmd_plan(args: argparse.Namespace) -> int:
    from .api import plan_compaction

    plan = plan_compaction(_load_table(args), config=_config(args))
    if args.format == "json":
        print(plan.to_json())
    elif args.format == "sql":
        catalog = args.spark_catalog or args.catalog
        print(";\n".join(plan.to_spark_sql(catalog=catalog, table=args.table))
              + (";" if plan else ""))
    elif args.format == "where":
        print("\n".join(plan.where_clauses()))
    else:
        print(format_plan_table(plan))
    return 0


def _cmd_rank(args: argparse.Namespace) -> int:
    from .ranking import rank_partitions

    impacts = rank_partitions(_load_table(args), config=_config(args))
    if not args.all:
        impacts = [i for i in impacts if i.benefit_per_scan > 0]
    impacts = impacts[: args.top] if args.top else impacts
    if args.format == "json":
        print(json.dumps([i.to_dict() for i in impacts], indent=2, default=str))
    else:
        print(format_rank_table(impacts))
    return 0


def _cmd_demo(args: argparse.Namespace) -> int:
    import pathlib

    import matplotlib

    matplotlib.use("Agg")
    from .advisor import recommend
    from .evaluate import evaluate_baseline, simulate_files_after, sweep
    from .models import aggregate_files
    from .ranking import rank_stats
    from .simulate import generate_table
    from .viz import (
        plot_file_size_histogram,
        plot_partition_importance,
        plot_partition_map,
        plot_temperature_sweep,
        plot_tradeoff,
    )

    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    cfg = _config(args)
    files = generate_table(seed=args.seed)
    stats = aggregate_files(files, cfg.min_file_size, cfg.max_file_size)
    plan = recommend(stats, cfg)
    note = f"Synthetic table (seed {args.seed})"
    figs = {
        "tradeoff.png": plot_tradeoff(sweep(stats, config=cfg), evaluate_baseline(stats, cfg),
                                      note=note),
        "temperature_sweep.png": plot_temperature_sweep(sweep(stats, config=cfg), note=note),
        "partition_map.png": plot_partition_map(plan, cfg, note=note),
        "file_sizes.png": plot_file_size_histogram(
            files, simulate_files_after(files, plan, cfg), cfg, note=note),
        "importance.png": plot_partition_importance(rank_stats(stats, cfg), note=note),
    }
    for name, fig in figs.items():
        fig.savefig(out / name, dpi=150, bbox_inches="tight", facecolor="white")
        print(out / name)
    print(plan)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="iceberg-smart-compaction",
        description="Decide which Iceberg partitions are worth compacting.",
    )
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = p.add_subparsers(dest="command", required=True)

    def common(sp: argparse.ArgumentParser, table: bool = True) -> None:
        if table:
            sp.add_argument("--catalog", required=True, help="pyiceberg catalog name")
            sp.add_argument("--table", required=True, help="namespace.table")
            sp.add_argument("--catalog-property", action="append", metavar="KEY=VALUE",
                            help="extra catalog property (repeatable)")
        sp.add_argument("--temperature", "-t", default="balanced",
                        help="0..1 or frugal|conservative|balanced|aggressive|eager")
        sp.add_argument("--target-file-size-mb", type=float,
                        help="default: the table's write.target-file-size-bytes, else 256")
        sp.add_argument("--min-file-size-mb", type=float, help="default: half the target")
        sp.add_argument("--max-file-size-mb", type=float, help="default: twice the target")
        if table:
            sp.add_argument("--ignore-table-properties", action="store_true",
                            help="don't take the target file size from the table")

    sp = sub.add_parser("plan", help="list partitions to compact")
    common(sp)
    sp.add_argument("--format", choices=["table", "json", "sql", "where"], default="table")
    sp.add_argument("--spark-catalog", help="catalog name to use in generated CALL statements")
    sp.add_argument("--max-partitions", type=int)
    sp.add_argument("--max-rewrite-gb", type=float)
    sp.set_defaults(func=_cmd_plan)

    sp = sub.add_parser("rank", help="rank every partition by expected impact")
    common(sp)
    sp.add_argument("--format", choices=["table", "json"], default="table")
    sp.add_argument("--top", type=int, default=25, help="show the top N (0 = all)")
    sp.add_argument("--all", action="store_true", help="include partitions with no benefit")
    sp.set_defaults(func=_cmd_rank)

    sp = sub.add_parser("demo", help="run on a synthetic table and write charts")
    common(sp, table=False)
    sp.add_argument("--out", default="compaction-demo")
    sp.add_argument("--seed", type=int, default=7)
    sp.set_defaults(func=_cmd_demo)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
