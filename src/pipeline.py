import json
from pathlib import Path
import time
import pyarrow.parquet as pq
import ray

from src.aggregators import IdempotentAggregatorActor, merge_aggregates, tree_reduce_refs
from src.parser import parse_pgn_text_heavy, parse_pgn_text_light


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
    timeline_path: Path | None = None,
) -> dict:
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_dir = output_dir / "parquet"
    parquet_dir.mkdir(exist_ok=True)

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    shards = manifest["shards"]
    cfg_ref = ray.put({"mode": mode, "write_parquet": True})

    t0 = time.perf_counter()
    actor = IdempotentAggregatorActor.remote() if agg_strategy == "actor" else None
    in_flight: list[ray.ObjectRef] = []
    driver_agg: dict[str, dict] = {}
    partial_refs: list[ray.ObjectRef] = []
    actor_ack_refs: list[ray.ObjectRef] = []

    for shard in shards:
        ref = parse_shard_task.remote(
            shard["shard_id"],
            shard["path"],
            str(parquet_dir),
            cfg_ref,
        )
        in_flight.append(ref)

        if len(in_flight) >= max_in_flight:
            done, in_flight = ray.wait(in_flight, num_returns=1)
            for completed in done:
                shard_id, partial, _ = ray.get(completed)
                if agg_strategy == "partial":
                    merge_aggregates(driver_agg, partial)
                elif agg_strategy == "actor":
                    actor_ack_refs.append(actor.add_partial.remote(shard_id, partial))
                elif agg_strategy == "tree":
                    partial_refs.append(ray.put(partial))

    while in_flight:
        done, in_flight = ray.wait(in_flight, num_returns=1)
        for completed in done:
            shard_id, partial, _ = ray.get(completed)
            if agg_strategy == "partial":
                merge_aggregates(driver_agg, partial)
            elif agg_strategy == "actor":
                actor_ack_refs.append(actor.add_partial.remote(shard_id, partial))
            elif agg_strategy == "tree":
                partial_refs.append(ray.put(partial))

    if agg_strategy == "actor":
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
    }
