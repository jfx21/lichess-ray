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


def tree_reduce_refs(refs: list[ray.ObjectRef]) -> dict[str, dict]:
    if not refs:
        return {}
    current = list(refs)
    while len(current) > 1:
        next_level = []
        for i in range(0, len(current), 2):
            if i + 1 < len(current):
                next_level.append(reduce_pair.remote(current[i], current[i + 1]))
            else:
                next_level.append(current[i])
        current = next_level
    return ray.get(current[0])


@ray.remote(max_restarts=3, max_task_retries=-1)
class IdempotentAggregatorActor:
    def __init__(self) -> None:
        self.state: dict[str, dict] = {}
        self.processed_shards: set[str] = set()

    def add_partial(self, shard_id: str, partial: dict[str, dict]) -> bool:
        if shard_id in self.processed_shards:
            return False
        merge_aggregates(self.state, partial)
        self.processed_shards.add(shard_id)
        return True

    def get_result(self) -> dict[str, Any]:
        return {
            "aggregates": self.state,
            "processed_shards": len(self.processed_shards),
        }
