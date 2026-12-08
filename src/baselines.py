import json
from multiprocessing import Pool
from pathlib import Path
import time
import pyarrow.parquet as pq

from src.aggregators import merge_aggregates
from src.parser import parse_pgn_text_heavy, parse_pgn_text_light

def resolve_shard_path(manifest_path: Path, raw_path: str) -> str:
    candidate = Path(raw_path)
    if candidate.exists():
        return str(candidate)
    return str(manifest_path.parent / candidate.name)

def _process_shard(args: tuple[str, str, str, str, bool]) -> tuple[str, dict, str]:
    shard_id, shard_path, parquet_dir, mode, write_parquet = args
    text = Path(shard_path).read_text(encoding="utf-8", errors="replace")
    parser_fn = parse_pgn_text_heavy if mode == "heavy" else parse_pgn_text_light
    partial_agg, table = parser_fn(text)

    parquet_path = ""
    if write_parquet and table.num_rows > 0:
        out_path = Path(parquet_dir) / f"{shard_id}.parquet"
        pq.write_table(table, out_path, compression="zstd")
        parquet_path = str(out_path)

    return shard_id, partial_agg, parquet_path


def _save_aggregates(output_dir: Path, final_agg: dict[str, dict]) -> None:
    serializable = {
        section: {"|".join(map(str, k)): v for k, v in counts.items()}
        for section, counts in final_agg.items()
    }
    (output_dir / "aggregates.json").write_text(
        json.dumps(serializable, indent=2), encoding="utf-8"
    )


def run_single_process(
    manifest_path: Path,
    output_dir: Path,
    mode: str = "light",
    write_parquet: bool = True,
    max_shards: int | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = output_dir / "parquet"
    parquet_dir.mkdir(exist_ok=True)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    shards = manifest["shards"][:max_shards]

    t0 = time.perf_counter()
    final_agg: dict[str, dict] = {}
    for shard in shards:
        _, partial, _ = _process_shard(
            (shard["shard_id"], resolve_shard_path(manifest_path, shard["path"]), str(parquet_dir), mode, write_parquet)
        )
        merge_aggregates(final_agg, partial)
    elapsed = time.perf_counter() - t0

    _save_aggregates(output_dir, final_agg)
    return {
        "elapsed_sec": elapsed,
        "shards_count": len(shards),
        "total_games": sum(s["games"] for s in shards),
        "total_bytes": sum(s.get("bytes", 0) for s in shards),
    }


def run_multiprocessing(
    manifest_path: Path,
    output_dir: Path,
    workers: int,
    mode: str = "light",
    write_parquet: bool = True,
    max_shards: int | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = output_dir / "parquet"
    parquet_dir.mkdir(exist_ok=True)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    shards = manifest["shards"][:max_shards]
    tasks = [
        (shard["shard_id"], resolve_shard_path(manifest_path, shard["path"]), str(parquet_dir), mode, write_parquet)
        for shard in shards
    ]

    final_agg: dict[str, dict] = {}
    with Pool(processes=workers) as pool:
        pool.map(abs, range(workers))
        t0 = time.perf_counter()
        for _, partial, _ in pool.imap_unordered(_process_shard, tasks):
            merge_aggregates(final_agg, partial)
        elapsed = time.perf_counter() - t0

    _save_aggregates(output_dir, final_agg)
    return {
        "elapsed_sec": elapsed,
        "shards_count": len(shards),
        "total_games": sum(s["games"] for s in shards),
        "total_bytes": sum(s.get("bytes", 0) for s in shards),
    }
