import argparse
import json
import os
import shutil
import time
from pathlib import Path
import ray

from src.baselines import run_multiprocessing, run_single_process
from src.metrics import ResourceSampler, append_csv, summarize_runs
from src.pipeline import run_ray_pipeline, run_ray_stream_pipeline


def init_ray_if_needed(workers: int | None, object_store_mb: int | None) -> bool:
    if ray.is_initialized():
        return False
    ray_address = os.environ.get("RAY_ADDRESS")
    if ray_address:
        ray.init(address=ray_address, ignore_reinit_error=True)
        return True

    kwargs: dict = {"ignore_reinit_error": True}
    if workers is not None:
        kwargs["num_cpus"] = workers
    if object_store_mb is not None:
        kwargs["object_store_memory"] = object_store_mb * 1024 * 1024
    ray_tmpdir = os.environ.get("RAY_TMPDIR")
    if ray_tmpdir:
        kwargs["_temp_dir"] = ray_tmpdir
    ray.init(**kwargs)
    return True


def aggregates_match(path_a: Path, path_b: Path) -> bool:
    a = json.loads(path_a.read_text(encoding="utf-8"))
    b = json.loads(path_b.read_text(encoding="utf-8"))
    return a == b


def execute_once(args: argparse.Namespace, run_dir: Path, save_timeline: bool) -> dict:
    start_ts = time.time()
    sampler = ResourceSampler()
    sampler.start()

    if args.backend == "single":
        res = run_single_process(
            manifest_path=Path(args.manifest),
            output_dir=run_dir,
            mode=args.mode,
            write_parquet=not args.no_parquet,
            max_shards=args.max_shards,
        )
    elif args.backend == "mp":
        res = run_multiprocessing(
            manifest_path=Path(args.manifest),
            output_dir=run_dir,
            workers=args.workers,
            mode=args.mode,
            write_parquet=not args.no_parquet,
            max_shards=args.max_shards,
        )
    else:
        timeline_path = run_dir / "timeline.json" if save_timeline else None
        if args.input_mode == "stream":
            res = run_ray_stream_pipeline(
                zst_path=Path(args.zst_input),
                output_dir=run_dir,
                games_per_chunk=args.chunk_games,
                mode=args.mode,
                max_in_flight=args.max_in_flight,
                write_parquet=not args.no_parquet,
                timeline_path=timeline_path,
            )
        else:
            res = run_ray_pipeline(
                manifest_path=Path(args.manifest),
                output_dir=run_dir,
                mode=args.mode,
                agg_strategy=args.agg,
                max_in_flight=args.max_in_flight,
                write_parquet=not args.no_parquet,
                timeline_path=timeline_path,
                max_shards=args.max_shards,
            )

    sys_metrics = sampler.stop()
    if not args.keep_parquet:
        shutil.rmtree(run_dir / "parquet", ignore_errors=True)
    elapsed = res["elapsed_sec"]
    total_games = res.get("total_games", 0)
    total_bytes = res.get("total_bytes", 0)

    record = {
        "start_ts": round(start_ts, 3),
        "elapsed_sec": round(elapsed, 4),
        "total_games": total_games,
        "total_bytes": total_bytes,
        "games_per_sec": round(total_games / elapsed, 2) if elapsed > 0 else 0.0,
        "mb_per_sec": round((total_bytes / (1024 * 1024)) / elapsed, 2) if elapsed > 0 else 0.0,
        **sys_metrics,
    }
    if args.reference:
        record["correct"] = aggregates_match(run_dir / "aggregates.json", Path(args.reference))
    return record


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--label", default="")
    parser.add_argument("--env", default=os.environ.get("BENCH_ENV", "native"))
    parser.add_argument("--backend", choices=["single", "mp", "ray"], default="ray")
    parser.add_argument("--input-mode", choices=["shards", "stream"], default="shards")
    parser.add_argument("--manifest", default="")
    parser.add_argument("--zst-input", default="")
    parser.add_argument("--chunk-games", type=int, default=10000)
    parser.add_argument("--max-shards", type=int, default=None)
    parser.add_argument("--mode", choices=["light", "heavy"], default="light")
    parser.add_argument("--agg", choices=["driver", "partial", "actor", "tree"], default="partial")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--max-in-flight", type=int, default=None)
    parser.add_argument("--object-store-mb", type=int, default=None)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--no-parquet", action="store_true")
    parser.add_argument("--keep-parquet", action="store_true")
    parser.add_argument("--reference", default="")
    parser.add_argument("--output-dir", required=True)
    args = parser.parse_args()
    if args.max_in_flight is None:
        args.max_in_flight = 2 * args.workers
    return args


def main() -> None:
    args = parse_args()
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    label = args.label or f"{args.backend}_{args.mode}_{args.agg}_{args.input_mode}_w{args.workers}"

    if args.input_mode == "shards" and not args.manifest:
        raise ValueError("Parametr --manifest jest wymagany dla --input-mode shards")
    if args.input_mode == "stream" and not args.zst_input:
        raise ValueError("Parametr --zst-input jest wymagany dla --input-mode stream")

    started_ray = False
    if args.backend == "ray":
        started_ray = init_ray_if_needed(args.workers, args.object_store_mb)

    try:
        for w in range(args.warmup):
            execute_once(args, out_dir / f"warmup_{w}", save_timeline=False)

        measured: list[dict] = []
        for run_idx in range(1, args.runs + 1):
            save_tl = args.backend == "ray" and run_idx == args.runs
            result = execute_once(args, out_dir / f"run_{run_idx}", save_timeline=save_tl)
            record = {
                "experiment": args.experiment,
                "label": label,
                "env": args.env,
                "backend": args.backend,
                "workers": args.workers,
                "mode": args.mode,
                "agg_strategy": args.agg,
                "input_mode": args.input_mode,
                "run_idx": run_idx,
                **result,
            }
            measured.append(record)
            append_csv(out_dir / "runs.csv", record)
            print(
                f"{args.experiment} {label} run={run_idx} "
                f"time={record['elapsed_sec']}s "
                f"games/s={record['games_per_sec']} "
                f"rss={record['driver_peak_rss_mb']}MB"
            )

        summary = summarize_runs(measured)
        append_csv(out_dir / "summary.csv", summary)
        print(
            f"{args.experiment} {label} median={summary['median_sec']}s "
            f"std={summary['std_sec']}s iqr={summary['iqr_sec']}s"
        )
    finally:
        if started_ray and not os.environ.get("RAY_ADDRESS"):
            ray.shutdown()


if __name__ == "__main__":
    main()
