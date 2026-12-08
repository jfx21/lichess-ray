import csv
from pathlib import Path
import statistics
import threading

from typing import Any
import psutil


def compute_speedup(t_base: float, t_p: float) -> float:
    return t_base / t_p if t_p > 0 else 0.0


def compute_efficiency(speedup: float, p: int) -> float:
    return speedup / p if p > 0 else 0.0


def compute_karp_flatt(speedup: float, p: int) -> float | None:
    if p <= 1 or speedup <= 0:
        return None
    return ((1.0 / speedup) - (1.0 / p)) / (1.0 - (1.0 / p))


def compute_iqr(values: list[float]) -> float:
    if len(values) < 2:
        return 0.0
    quantiles = statistics.quantiles(values, n=4)
    return quantiles[2] - quantiles[0]


class ResourceSampler:
    def __init__(self, interval_sec: float = 0.2) -> None:
        self.interval_sec = interval_sec
        self._proc = psutil.Process()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self.peak_rss_mb: float = 0.0
        self.cpu_samples: list[float] = []

    def _sample_loop(self) -> None:
        self._proc.cpu_percent(interval=None)
        while not self._stop_event.is_set():
            rss_mb = self._proc.memory_info().rss / (1024 * 1024)
            if rss_mb > self.peak_rss_mb:
                self.peak_rss_mb = rss_mb
            self.cpu_samples.append(self._proc.cpu_percent(interval=None))
            self._stop_event.wait(self.interval_sec)

    def start(self) -> None:
        self._stop_event.clear()
        self.peak_rss_mb = self._proc.memory_info().rss / (1024 * 1024)
        self.cpu_samples = []
        self._thread = threading.Thread(target=self._sample_loop, daemon=True)
        self._thread.start()

    def stop(self) -> dict[str, float]:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        avg_cpu = statistics.mean(self.cpu_samples) if self.cpu_samples else 0.0
        return {
            "driver_peak_rss_mb": round(self.peak_rss_mb, 2),
            "driver_avg_cpu_pct": round(avg_cpu, 2),
        }


def summarize_runs(run_records: list[dict[str, Any]]) -> dict[str, Any]:
    times = [r["elapsed_sec"] for r in run_records]
    games_per_sec = [r["games_per_sec"] for r in run_records]
    mb_per_sec = [r["mb_per_sec"] for r in run_records]
    rss_values = [r["driver_peak_rss_mb"] for r in run_records]

    base = dict(run_records[0])
    summary = {
        "experiment": base["experiment"],
        "label": base["label"],
        "env": base.get("env", ""),
        "backend": base["backend"],
        "workers": base["workers"],
        "mode": base["mode"],
        "agg_strategy": base["agg_strategy"],
        "input_mode": base["input_mode"],
        "runs": len(run_records),
        "total_games": base["total_games"],
        "median_sec": round(statistics.median(times), 4),
        "std_sec": round(statistics.stdev(times), 4) if len(times) > 1 else 0.0,
        "iqr_sec": round(compute_iqr(times), 4),
        "median_games_per_sec": round(statistics.median(games_per_sec), 2),
        "median_mb_per_sec": round(statistics.median(mb_per_sec), 2),
        "max_driver_rss_mb": round(max(rss_values), 2),
    }
    if "correct" in base:
        summary["all_correct"] = all(r["correct"] for r in run_records)
    return summary


def append_csv(csv_path: Path, row: dict[str, Any]) -> None:
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    file_exists = csv_path.exists()
    with csv_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(row.keys()))
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)
