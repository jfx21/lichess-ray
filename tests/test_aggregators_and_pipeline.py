import json
from pathlib import Path
import ray
import zstandard as zstd

from src.aggregators import IdempotentAggregatorActor, merge_aggregates, tree_reduce_refs
from src.baselines import run_multiprocessing, run_single_process
from src.importer import shard_pgn_zst
from src.pipeline import run_ray_pipeline


def test_idempotent_actor_ignores_duplicate_shards(ray_cluster) -> None:
    actor = IdempotentAggregatorActor.remote()
    partial_a = {"results": {("blitz", 1400, "1-0"): 3}}
    partial_b = {"results": {("blitz", 1400, "1-0"): 2, ("bullet", 1800, "0-1"): 1}}

    assert ray.get(actor.add_partial.remote("shard_00000", partial_a)) is True
    assert ray.get(actor.add_partial.remote("shard_00000", partial_a)) is False
    assert ray.get(actor.add_partial.remote("shard_00001", partial_b)) is True

    result = ray.get(actor.get_result.remote())
    assert result["processed_shards"] == 2
    assert result["aggregates"]["results"][("blitz", 1400, "1-0")] == 5
    assert result["aggregates"]["results"][("bullet", 1800, "0-1")] == 1


def test_tree_reduce_matches_sequential_merge(ray_cluster) -> None:
    partials = [
        {"results": {("blitz", 1400, "1-0"): i + 1}, "terminations": {("blitz", "checkmate"): 1}}
        for i in range(5)
    ]
    expected: dict = {}
    for p in partials:
        merge_aggregates(expected, p)

    refs = [ray.put(p) for p in partials]
    reduced = tree_reduce_refs(refs)
    assert reduced == expected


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

    for strategy in ("partial", "actor", "tree"):
        ray_dir = tmp_path / f"out_ray_{strategy}"
        run_ray_pipeline(
            manifest_path=manifest_path,
            output_dir=ray_dir,
            mode="light",
            agg_strategy=strategy,
            max_in_flight=2,
        )
        ray_agg = json.loads((ray_dir / "aggregates.json").read_text(encoding="utf-8"))
        assert ray_agg == base_agg
