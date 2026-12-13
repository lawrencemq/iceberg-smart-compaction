import pytest

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")

from iceberg_smart_compaction import (  # noqa: E402
    CompactionConfig,
    aggregate_files,
    rank_stats,
    recommend,
    viz,
)
from iceberg_smart_compaction.evaluate import (  # noqa: E402
    evaluate_baseline,
    evaluate_plan,
    simulate_files_after,
    sweep,
)
from iceberg_smart_compaction.simulate import generate_table  # noqa: E402


@pytest.fixture(scope="module")
def data():
    cfg = CompactionConfig()
    files = generate_table(seed=2)
    stats = aggregate_files(files, cfg.min_file_size, cfg.max_file_size)
    return cfg, files, stats, recommend(stats, cfg)


def _check(fig, tmp_path, name):
    from matplotlib.figure import Figure

    assert isinstance(fig, Figure)
    out = tmp_path / name
    fig.savefig(out)
    assert out.stat().st_size > 1000
    matplotlib.pyplot.close(fig)


def test_tradeoff(data, tmp_path):
    cfg, _, stats, _ = data
    fig = viz.plot_tradeoff(sweep(stats, [0, 0.25, 0.5, 0.75, 1], cfg),
                            evaluate_baseline(stats, cfg), note="synthetic")
    texts = [t.get_text() for t in fig.axes[0].texts]
    assert any(t.startswith("frugal") for t in texts)
    assert any(t.startswith("eager") for t in texts)
    _check(fig, tmp_path, "t.png")


def test_tradeoff_without_baseline_or_title(data, tmp_path):
    cfg, _, stats, _ = data
    _check(viz.plot_tradeoff(sweep(stats, [0.3], cfg), title=None), tmp_path, "t2.png")


def test_sweep(data, tmp_path):
    cfg, _, stats, _ = data
    fig = viz.plot_temperature_sweep(sweep(stats, config=cfg))
    assert len(fig.axes) == 4
    _check(fig, tmp_path, "s.png")


def test_partition_map(data, tmp_path):
    cfg, _, _, plan = data
    fig = viz.plot_partition_map(plan, cfg)
    labels = [t.get_text() for t in fig.axes[0].get_legend().get_texts()]
    assert any(label.startswith("left alone") for label in labels)
    assert any(label.startswith("compact: file layout") for label in labels)
    _check(fig, tmp_path, "m.png")


def test_partition_map_default_config(data, tmp_path):
    _, _, _, plan = data
    _check(viz.plot_partition_map(plan), tmp_path, "m2.png")


def test_histogram(data, tmp_path):
    cfg, files, _, plan = data
    fig = viz.plot_file_size_histogram(files, simulate_files_after(files, plan, cfg), cfg)
    _check(fig, tmp_path, "h.png")


def test_payback(data, tmp_path):
    cfg, _, stats, plan = data
    evals = [evaluate_plan(stats, plan, cfg, label="balanced"), evaluate_baseline(stats, cfg)]
    _check(viz.plot_payback(evals), tmp_path, "p.png")
    with pytest.raises(ValueError):
        viz.plot_payback(evals * 2)


def test_importance(data, tmp_path):
    cfg, _, stats, _ = data
    fig = viz.plot_partition_importance(rank_stats(stats, cfg), top=10)
    assert len(fig.axes[0].patches) == 10
    _check(fig, tmp_path, "i.png")
