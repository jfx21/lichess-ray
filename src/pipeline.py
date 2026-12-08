import io
import json
import time
from pathlib import Path

import pyarrow.parquet as pq
import ray
import zstandard as zstd

from src.aggregators import (
    IdempotentAggregatorActor,
    finalize_actor,
    merge_aggregates,
    submit_tree_reductions,
)
from src.parser import (
    accumulate_record,
    empty_aggregates,
    finalize_aggregates,
    parse_pgn_text_heavy,
    parse_pgn_text_light,
)


def resolve_shard_path(manifest_path: Path, raw_path: str) -> str:
    candidate = Path(raw_path)
    if candidate.exists():
        return str(candidate)
    return str(manifest_path.parent / candidate.name)


def _parse_and_write(text: str, task_id: str, output_dir: str, config: dict) -> tuple:
    parser_fn = parse_pgn_text_heavy if config["mode"] == "heavy" else parse_pgn_text_light
    partial_agg, table = parser_fn(text)

    parquet_path = ""
    if config.get("write_parquet", True) and table.num_rows > 0:
        out_path = Path(output_dir) / f"{task_id}.parquet"
        pq.write_table(table, out_path, compression="zstd")
        parquet_path = str(out_path)

    payload = table.to_pylist() if config.get("return_records") else partial_agg
    return payload, parquet_path


def _merge_chunk_results(final_agg: dict[str, dict], refs: list[ray.ObjectRef]) -> None:
    for _, partial_agg, _ in ray.get(refs):
        merge_aggregates(final_agg, partial_agg)


def _save_aggregates(output_dir: Path, final_agg: dict[str, dict]) -> None:
    serializable = {
        section: {"|".join(map(str, k)): v for k, v in counts.items()}
        for section, counts in final_agg.items()
    }
    (output_dir / "aggregates.json").write_text(
        json.dumps(serializable, indent=2), encoding="utf-8"
    )


@ray.remote(max_retries=3, num_returns=2)
def parse_shard_task(
    shard_id: str,
    shard_path: str,
    output_dir: str,
    config: dict,
) -> tuple:
    text = Path(shard_path).read_text(encoding="utf-8", errors="replace")
    return _parse_and_write(text, shard_id, output_dir, config)


@ray.remote(max_retries=3)
def parse_text_chunk_task(
    chunk_id: str,
    text: str,
    output_dir: str,
    config: dict,
) -> tuple[str, dict, str]:
    partial_agg, parquet_path = _parse_and_write(text, chunk_id, output_dir, config)
    return chunk_id, partial_agg, parquet_path


def run_ray_pipeline(
    manifest_path: Path,
    output_dir: Path,
    mode: str = "light",
    agg_strategy: str = "partial",
    max_in_flight: int = 16,
    write_parquet: bool = True,
    timeline_path: Path | None = None,
    checkpoint_every: int = 25,
    max_shards: int | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = output_dir / "parquet"
    parquet_dir.mkdir(exist_ok=True)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    shards = manifest["shards"][:max_shards]
    cfg_ref = ray.put(
        {
            "mode": mode,
            "write_parquet": write_parquet,
            "return_records": agg_strategy == "driver",
        }
    )

    t0 = time.perf_counter()
    actor = None
    if agg_strategy == "actor":
        checkpoint_path = output_dir / "aggregator_checkpoint.pkl"
        checkpoint_path.unlink(missing_ok=True)
        actor = IdempotentAggregatorActor.remote(str(checkpoint_path), checkpoint_every)

    pending: dict[ray.ObjectRef, tuple[str, ray.ObjectRef]] = {}
    driver_agg: dict[str, dict] = {}
    raw_driver_agg = empty_aggregates()
    tree_queue: list[ray.ObjectRef] = []
    actor_ack_refs: list[ray.ObjectRef] = []
    actor_partial_refs: dict[str, ray.ObjectRef] = {}

    def handle_completed(completed_refs: list[ray.ObjectRef]) -> None:
        for ready_ref in completed_refs:
            shard_id, agg_ref = pending.pop(ready_ref)
            if agg_strategy == "driver":
                for rec in ray.get(agg_ref):
                    accumulate_record(raw_driver_agg, rec)
            elif agg_strategy == "partial":
                merge_aggregates(driver_agg, ray.get(agg_ref))
            elif agg_strategy == "actor":
                assert actor is not None
                actor_partial_refs[shard_id] = agg_ref
                actor_ack_refs.append(actor.add_partial.remote(shard_id, agg_ref))
            elif agg_strategy == "tree":
                tree_queue.append(agg_ref)
                submit_tree_reductions(tree_queue)

    for shard in shards:
        payload_ref, meta_ref = parse_shard_task.remote(
            shard["shard_id"],
            resolve_shard_path(manifest_path, shard["path"]),
            str(parquet_dir),
            cfg_ref,
        )
        pending[meta_ref] = (shard["shard_id"], payload_ref)

        if len(pending) >= max_in_flight:
            done, _ = ray.wait(list(pending), num_returns=1)
            handle_completed(done)

    while pending:
        done, _ = ray.wait(list(pending), num_returns=1)
        handle_completed(done)

    if agg_strategy == "driver":
        final_agg = finalize_aggregates(raw_driver_agg)
    elif agg_strategy == "actor":
        final_agg = finalize_actor(actor, actor_ack_refs, actor_partial_refs)
        ray.kill(actor)
    elif agg_strategy == "tree":
        final_agg = ray.get(tree_queue[0]) if tree_queue else {}
    else:
        final_agg = driver_agg

    elapsed = time.perf_counter() - t0

    if timeline_path is not None:
        ray.timeline(filename=str(timeline_path))

    _save_aggregates(output_dir, final_agg)

    return {
        "elapsed_sec": elapsed,
        "shards_count": len(shards),
        "total_games": sum(s["games"] for s in shards),
        "total_bytes": sum(s.get("bytes", 0) for s in shards),
    }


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
            ready_refs, in_flight = ray.wait(in_flight, num_returns=1)
            _merge_chunk_results(final_agg, ready_refs)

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

    _merge_chunk_results(final_agg, in_flight)

    elapsed = time.perf_counter() - t0
    if timeline_path is not None:
        ray.timeline(filename=str(timeline_path))

    _save_aggregates(output_dir, final_agg)

    return {
        "elapsed_sec": elapsed,
        "shards_count": chunk_idx,
        "total_games": total_games,
        "total_bytes": total_bytes,
    }
