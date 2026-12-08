import os
import pickle
from pathlib import Path
from typing import Any

import ray


def merge_aggregates(dst: dict[str, dict], src: dict[str, dict]) -> dict[str, dict]:
    for section, counts in src.items():
        target = dst.setdefault(section, {})
        for key, val in counts.items():
            target[key] = target.get(key, 0) + val
    return dst


@ray.remote
def reduce_pair(agg_a: dict[str, dict], agg_b: dict[str, dict]) -> dict[str, dict]:
    merged: dict[str, dict] = {}
    merge_aggregates(merged, agg_a)
    merge_aggregates(merged, agg_b)
    return merged


def submit_tree_reductions(queue: list[ray.ObjectRef]) -> None:
    while len(queue) >= 2:
        left = queue.pop(0)
        right = queue.pop(0)
        queue.append(reduce_pair.remote(left, right))


@ray.remote(max_restarts=3, max_task_retries=-1)
class IdempotentAggregatorActor:

    def __init__(self, checkpoint_path: str | None = None, checkpoint_every: int = 25) -> None:
        self.state: dict[str, dict] = {}
        self.processed_shards: set[str] = set()
        self.checkpoint_path = checkpoint_path
        self.checkpoint_every = max(1, checkpoint_every)
        self.since_checkpoint = 0
        if checkpoint_path and Path(checkpoint_path).exists():
            with open(checkpoint_path, "rb") as f:
                saved = pickle.load(f)
            self.state = saved["state"]
            self.processed_shards = set(saved["processed"])

    def _checkpoint(self) -> None:
        if not self.checkpoint_path:
            return
        tmp_path = f"{self.checkpoint_path}.tmp"
        with open(tmp_path, "wb") as f:
            pickle.dump({"state": self.state, "processed": list(self.processed_shards)}, f)
        os.replace(tmp_path, self.checkpoint_path)
        self.since_checkpoint = 0

    def add_partial(self, shard_id: str, partial: dict[str, dict]) -> bool:
        if shard_id in self.processed_shards:
            return False
        merge_aggregates(self.state, partial)
        self.processed_shards.add(shard_id)
        self.since_checkpoint += 1
        if self.since_checkpoint >= self.checkpoint_every:
            self._checkpoint()
        return True

    def processed_ids(self) -> list[str]:
        return list(self.processed_shards)

    def get_result(self) -> dict[str, Any]:
        return {
            "aggregates": self.state,
            "processed_shards": len(self.processed_shards),
        }


def finalize_actor(
    actor: ray.actor.ActorHandle,
    ack_refs: list[ray.ObjectRef],
    partial_refs: dict[str, ray.ObjectRef],
    max_rounds: int = 5,
) -> dict[str, dict]:
    ray.get(ack_refs)
    for _ in range(max_rounds):
        processed = set(ray.get(actor.processed_ids.remote()))
        missing = [sid for sid in partial_refs if sid not in processed]
        if not missing:
            break
        ray.get([actor.add_partial.remote(sid, partial_refs[sid]) for sid in missing])
    else:
        raise RuntimeError("Aggregator actor failed to reconcile its state after restarts")

    return ray.get(actor.get_result.remote())["aggregates"]
