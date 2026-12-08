import json
from pathlib import Path
import time
import pyarrow.parquet as pq
import ray

from src.aggregators import IdempotentAggregatorActor, merge_aggregates, tree_reduce_refs
from src.parser import parse_pgn_text_heavy, parse_pgn_text_light

import io
import zstandard as zstd
from src.parser import accumulate_record, empty_aggregates, finalize_aggregates


def resolve_shard_path(manifest_path: Path, raw_path: str) -> str:
    candidate = Path(raw_path)
    if candidate.exists():
        return str(candidate)
    return str(manifest_path.parent / candidate.name)

@ray.remote(max_retries=3)
def parse_shard_task(
    shard_id: str,
    shard_path: str,
    output_dir: str,
    config: dict,
) -> tuple[str, dict, str]:
    text = Path(shard_path).read_text(encoding="utf-8", errors="replace")
    parser_fn = parse_pgn_text_heavy if config["mode"] == "heavy" else parse_pgn_text_light
    partial_agg, table = parser_fn(text)

    parquet_path = ""
    if config.get("write_parquet", True) and table.num_rows > 0:
        out_path = Path(output_dir) / f"{shard_id}.parquet"
        pq.write_table(table, out_path, compression="zstd")
        parquet_path = str(out_path)

    return shard_id, partial_agg, parquet_path


def run_ray_pipeline(
    manifest_path: Path,
    output_dir: Path,
    mode: str = "light",
    agg_strategy: str = "partial",
    max_in_flight: int = 16,
    write_parquet: bool = True,
    timeline_path: Path | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = output_dir / "parquet"
    parquet_dir.mkdir(exist_ok=True)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    shards = manifest["shards"]
    cfg_ref = ray.put({"mode": mode, "write_parquet": write_parquet})

    t0 = time.perf_counter()
    actor = IdempotentAggregatorActor.remote() if agg_strategy == "actor" else None
    in_flight: list[ray.ObjectRef] = []
    driver_agg: dict[str, dict] = {}
    raw_driver_agg = empty_aggregates()
    partial_refs: list[ray.ObjectRef] = []
    actor_ack_refs: list[ray.ObjectRef] = []

    def handle_completed(completed_refs: list[ray.ObjectRef]) -> None:
        for completed in completed_refs:
            shard_id, payload, _ = ray.get(completed)
            if agg_strategy == "driver":
                for rec in payload:
                    accumulate_record(raw_driver_agg, rec)
            elif agg_strategy == "partial":
                merge_aggregates(driver_agg, payload)
            elif agg_strategy == "actor":
                actor_ack_refs.append(actor.add_partial.remote(shard_id, payload))
            elif agg_strategy == "tree":
                partial_refs.append(ray.put(payload))

    task_fn = parse_shard_raw_task if agg_strategy == "driver" else parse_shard_task

    for shard in shards:
        ref = task_fn.remote(
            shard["shard_id"],
            resolve_shard_path(manifest_path, shard["path"]),
            str(parquet_dir),
            cfg_ref,
        )
        in_flight.append(ref)

        if len(in_flight) >= max_in_flight:
            done, in_flight = ray.wait(in_flight, num_returns=1)
            handle_completed(done)

    while in_flight:
        done, in_flight = ray.wait(in_flight, num_returns=1)
        handle_completed(done)

    if agg_strategy == "driver":
        final_agg = finalize_aggregates(raw_driver_agg)
    elif agg_strategy == "actor":
        ray.get(actor_ack_refs)
        final_agg = ray.get(actor.get_result.remote())["aggregates"]
    elif agg_strategy == "tree":
        final_agg = tree_reduce_refs(partial_refs)
    else:
        final_agg = driver_agg

    elapsed = time.perf_counter() - t0

    if timeline_path is not None:
        ray.timeline(filename=str(timeline_path))

    serializable = {
        section: {"|".join(map(str, k)): v for k, v in counts.items()}
        for section, counts in final_agg.items()
    }
    (output_dir / "aggregates.json").write_text(
        json.dumps(serializable, indent=2), encoding="utf-8"
    )

    return {
        "elapsed_sec": elapsed,
        "shards_count": len(shards),
        "total_games": sum(s["games"] for s in shards),
        "total_bytes": sum(s.get("bytes", 0) for s in shards),
    }
    

@ray.remote(max_retries=3)
def parse_shard_raw_task(
    shard_id: str,
    shard_path: str,
    output_dir: str,
    config: dict,
) -> tuple[str, list[dict], str]:
    text = Path(shard_path).read_text(encoding="utf-8", errors="replace")
    parser_fn = parse_pgn_text_heavy if config["mode"] == "heavy" else parse_pgn_text_light
    _, table = parser_fn(text)

    parquet_path = ""
    if config.get("write_parquet", True) and table.num_rows > 0:
        out_path = Path(output_dir) / f"{shard_id}.parquet"
        pq.write_table(table, out_path, compression="zstd")
        parquet_path = str(out_path)

    return shard_id, table.to_pylist(), parquet_path


@ray.remote(max_retries=3)
def parse_text_chunk_task(
    chunk_id: str,
    text: str,
    output_dir: str,
    config: dict,
) -> tuple[str, dict, str]:
    parser_fn = parse_pgn_text_heavy if config["mode"] == "heavy" else parse_pgn_text_light
    partial_agg, table = parser_fn(text)

    parquet_path = ""
    if config.get("write_parquet", True) and table.num_rows > 0:
        out_path = Path(output_dir) / f"{chunk_id}.parquet"
        pq.write_table(table, out_path, compression="zstd")
        parquet_path = str(out_path)

    return chunk_id, partial_agg, parquet_path


def run_ray_stream_pipeline(
    zst_path: Path,
    output_dir: Path,
    games_per_chunk: int = 10000,
    mode: str = "light",
    max_in_flight: int = 16,
    write_parquet: bool = True,
    timeline_path: Path | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = output_dir / "parquet"
    parquet_dir.mkdir(exist_ok=True)

    cfg_ref = ray.put({"mode": mode, "write_parquet": write_parquet})
    dctx = zstd.ZstdDecompressor()

    t0 = time.perf_counter()
    in_flight: list[ray.ObjectRef] = []
    final_agg: dict[str, dict] = {}
    chunk_idx = 0
    total_games = 0
    total_bytes = 0
    buf: list[str] = []
    games_in_buf = 0
    in_movetext = False

    def submit_buf() -> None:
        nonlocal chunk_idx, buf, games_in_buf, total_bytes, in_flight
        if not buf:
            return
        chunk_text = "".join(buf)
        total_bytes += len(chunk_text.encode("utf-8"))
        text_ref = ray.put(chunk_text)
        ref = parse_text_chunk_task.remote(
            f"chunk_{chunk_idx:05d}", text_ref, str(parquet_dir), cfg_ref
        )
        in_flight.append(ref)
        chunk_idx += 1
        buf = []
        games_in_buf = 0

        if len(in_flight) >= max_in_flight:
            done, in_flight = ray.wait(in_flight, num_returns=1)
            for completed in done:
                _, partial, _ = ray.get(completed)
                merge_aggregates(final_agg, partial)

    with zst_path.open("rb") as raw_in:
        with dctx.stream_reader(raw_in) as reader:
            text_stream = io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
            for line in text_stream:
                if line.startswith("[Event ") and in_movetext:
                    games_in_buf += 1
                    total_games += 1
                    in_movetext = False
                    if games_in_buf >= games_per_chunk:
                        submit_buf()
                elif not line.startswith("[") and line.strip():
                    in_movetext = True
                buf.append(line)

    if in_movetext:
        total_games += 1
    submit_buf()

    while in_flight:
        done, in_flight = ray.wait(in_flight, num_returns=1)
        for completed in done:
            _, partial, _ = ray.get(completed)
            merge_aggregates(final_agg, partial)

    elapsed = time.perf_counter() - t0
    if timeline_path is not None:
        ray.timeline(filename=str(timeline_path))

    serializable = {
        section: {"|".join(map(str, k)): v for k, v in counts.items()}
        for section, counts in final_agg.items()
    }
    (output_dir / "aggregates.json").write_text(
        json.dumps(serializable, indent=2), encoding="utf-8"
    )

    return {
        "elapsed_sec": elapsed,
        "shards_count": chunk_idx,
        "total_games": total_games,
        "total_bytes": total_bytes,
    }
