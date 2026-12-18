#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

EXP=E3
WEAK_DATASET="${WEAK_DATASET:-2017-01}"
SHARDS_PER_WORKER="${SHARDS_PER_WORKER:-64}"
WORKERS_LIST="${WORKERS_LIST:-1 2 4 6 8 10 12 14}"
SIZE_DATASETS="${SIZE_DATASETS:-2013-01 2015-01 2016-01 2017-01}"
SIZE_WORKERS="${SIZE_WORKERS:-12}"

for p in $WORKERS_LIST; do
    tag=$(printf "%02d" "$p")
    ARGS=(--manifest "$(manifest "$WEAK_DATASET")" --max-shards $((SHARDS_PER_WORKER * p)))
    bench "$EXP" "weak_ray_p$tag" --backend ray --workers "$p" "${ARGS[@]}"
    if [[ "${RUN_MP:-1}" == "1" ]]; then
        bench "$EXP" "weak_mp_p$tag"  --backend mp  --workers "$p" "${ARGS[@]}"
    fi
done

for ds in $SIZE_DATASETS; do
    ARGS=(--manifest "$(manifest "$ds")" --reference "$(reference "$ds")")
    bench "$EXP" "size_ray_$ds" --backend ray --workers "$SIZE_WORKERS" "${ARGS[@]}"
    if [[ "${RUN_MP:-1}" == "1" ]]; then
        bench "$EXP" "size_mp_$ds"  --backend mp  --workers "$SIZE_WORKERS" "${ARGS[@]}"
    fi
done
