import json
from pathlib import Path
import ray
import zstandard as zstd

from src.aggregators import (
    IdempotentAggregatorActor,
    finalize_actor,
)
from src.baselines import run_multiprocessing, run_single_process
from src.importer import shard_pgn_zst
from src.pipeline import run_ray_pipeline, run_ray_stream_pipeline


def test_idempotent_actor_ignores_duplicate_shards(ray_cluster) -> None:
    actor = IdempotentAggregatorActor.remote()
    partial_a = {"results": {("blitz", 1400, "1-0"): 3}}
    partial_b = {"results": {("blitz", 1400, "1-0"): 2, ("bullet", 1800, "0-1"): 1}}

    assert ray.get(actor.add_partial.remote("shard_00000", partial_a)) is True
    assert ray.get(actor.add_partial.remote("shard_00000", partial_a)) is False
    assert ray.get(actor.add_partial.remote("shard_00001", partial_b)) is True

    result: dict = ray.get(actor.get_result.remote())
    assert result["processed_shards"] == 2
    assert result["aggregates"]["results"][("blitz", 1400, "1-0")] == 5
    assert result["aggregates"]["results"][("bullet", 1800, "0-1")] == 1


def test_actor_recovers_after_kill_with_checkpoint_and_reconciliation(
    tmp_path: Path, ray_cluster
) -> None:
    ckpt = tmp_path / "ckpt.pkl"
    actor = IdempotentAggregatorActor.remote(str(ckpt), 2)
    partials = {f"s{i}": {"results": {("blitz", 1400, "1-0"): i + 1}} for i in range(5)}
    refs = {sid: ray.put(p) for sid, p in partials.items()}

    acks = [actor.add_partial.remote(sid, refs[sid]) for sid in ["s0", "s1", "s2"]]
    ray.get(acks)
    ray.kill(actor, no_restart=False)

    acks += [actor.add_partial.remote(sid, refs[sid]) for sid in ["s3", "s4"]]
    final = finalize_actor(actor, acks, refs)

    assert final["results"][("blitz", 1400, "1-0")] == sum(range(1, 6))



def test_all_backends_and_strategies_produce_same_aggregates(
    tmp_path: Path, sample_pgn: str, ray_cluster
) -> None:
    zst_path = tmp_path / "sample.pgn.zst"
    zst_path.write_bytes(zstd.ZstdCompressor().compress(sample_pgn.encode("utf-8")))
    manifest_path = shard_pgn_zst(zst_path, tmp_path / "shards", games_per_shard=2)

    single_dir = tmp_path / "out_single"
    mp_dir = tmp_path / "out_mp"
    run_single_process(manifest_path, single_dir, mode="light")
    run_multiprocessing(manifest_path, mp_dir, workers=2, mode="light")

    base_agg = json.loads((single_dir / "aggregates.json").read_text(encoding="utf-8"))
    mp_agg = json.loads((mp_dir / "aggregates.json").read_text(encoding="utf-8"))
    assert mp_agg == base_agg

    for strategy in ("driver", "partial", "actor", "tree"):
        ray_dir = tmp_path / f"out_ray_{strategy}"
        run_ray_pipeline(
            manifest_path=manifest_path,
            output_dir=ray_dir,
            mode="light",
            agg_strategy=strategy,
            max_in_flight=2,
        )
        ray_agg = json.loads((ray_dir / "aggregates.json").read_text(encoding="utf-8"))
        assert ray_agg == base_agg, strategy

    stream_dir = tmp_path / "out_stream"
    res = run_ray_stream_pipeline(zst_path, stream_dir, games_per_chunk=2, max_in_flight=2)
    stream_agg = json.loads((stream_dir / "aggregates.json").read_text(encoding="utf-8"))
    assert stream_agg == base_agg
    assert res["total_games"] == 7


def test_no_parquet_writes_no_files(tmp_path: Path, sample_pgn: str, ray_cluster) -> None:
    zst_path = tmp_path / "sample.pgn.zst"
    zst_path.write_bytes(zstd.ZstdCompressor().compress(sample_pgn.encode("utf-8")))
    manifest_path = shard_pgn_zst(zst_path, tmp_path / "shards", games_per_shard=2)
    out = tmp_path / "out"
    run_ray_pipeline(manifest_path, out, write_parquet=False, max_in_flight=2)
    assert list(out.rglob("*.parquet")) == []


def test_max_shards_limits_input(tmp_path: Path, sample_pgn: str, ray_cluster) -> None:
    zst_path = tmp_path / "sample.pgn.zst"
    zst_path.write_bytes(zstd.ZstdCompressor().compress(sample_pgn.encode("utf-8")))
    manifest_path = shard_pgn_zst(zst_path, tmp_path / "shards", games_per_shard=2)

    ray_res = run_ray_pipeline(manifest_path, tmp_path / "ray", max_shards=2, max_in_flight=2)
    single_res = run_single_process(manifest_path, tmp_path / "single", max_shards=2)
    assert ray_res["shards_count"] == single_res["shards_count"] == 2
    assert ray_res["total_games"] == single_res["total_games"] == 4
