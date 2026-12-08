import pytest

from src.metrics import (
    compute_efficiency,
    compute_karp_flatt,
    compute_speedup,
    summarize_runs,
)


def test_scaling_formulas() -> None:
    s = compute_speedup(t_base=100.0, t_p=25.0)
    assert s == pytest.approx(4.0)
    assert compute_efficiency(s, p=4) == pytest.approx(1.0)
    assert compute_karp_flatt(s, p=4) == pytest.approx(0.0)

    s_serial = compute_speedup(t_base=100.0, t_p=100.0)
    assert compute_karp_flatt(s_serial, p=4) == pytest.approx(1.0)
    assert compute_karp_flatt(s_serial, p=1) is None

    s_partial = compute_speedup(t_base=100.0, t_p=40.0)
    assert compute_karp_flatt(s_partial, p=4) == pytest.approx(0.2)


def test_summarize_runs() -> None:
    records = [
        {
            "experiment": "E1",
            "label": "ray_w4",
            "backend": "ray",
            "workers": 4,
            "mode": "light",
            "agg_strategy": "partial",
            "input_mode": "shards",
            "total_games": 1000,
            "elapsed_sec": t,
            "games_per_sec": 1000.0 / t,
            "mb_per_sec": 10.0 / t,
            "driver_peak_rss_mb": rss,
        }
        for t, rss in [(10.0, 120.0), (12.0, 140.0), (14.0, 130.0)]
    ]
    summary = summarize_runs(records)

    assert summary["runs"] == 3
    assert summary["median_sec"] == pytest.approx(12.0)
    assert summary["std_sec"] == pytest.approx(2.0)
    assert summary["max_driver_rss_mb"] == pytest.approx(140.0)


def test_summarize_runs_env_and_correctness() -> None:
    records = [
        {
            "experiment": "E1", "label": "x", "env": "docker", "backend": "ray",
            "workers": 2, "mode": "light", "agg_strategy": "partial",
            "input_mode": "shards", "total_games": 10, "elapsed_sec": t,
            "games_per_sec": 1.0, "mb_per_sec": 1.0, "driver_peak_rss_mb": 1.0,
            "correct": ok,
        }
        for t, ok in [(1.0, True), (2.0, False)]
    ]
    summary = summarize_runs(records)
    assert summary["env"] == "docker"
    assert summary["all_correct"] is False
