#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "$0")/common.sh"

EXP=E7
DATASET="${DATASET:-2016-01}"
MAX_SHARDS="${MAX_SHARDS:-120}"
WORKERS_LIST="${WORKERS_LIST:-1 2 4 6 8 10 12 14}"

REF_NAME="E7_${DATASET}_m${MAX_SHARDS}_light"
REF_FILE="$OUT_DIR/$REF_NAME/run_1/aggregates.json"
REF_HOST_FILE="$HOST_OUT_DIR/$REF_NAME/run_1/aggregates.json"

if [[ ! -f "$REF_HOST_FILE" ]]; then
    echo "[run] reference $REF_NAME"

    "${PY[@]}" experiments/run_benchmarks.py \
        --experiment REF \
        --label "$REF_NAME" \
        --backend single \
        --workers 1 \
        --mode light \
        --runs 1 \
        --warmup 0 \
        --manifest "$(manifest "$DATASET")" \
        --max-shards "$MAX_SHARDS" \
        --output-dir "$OUT_DIR/$REF_NAME"
else
    echo "[skip] reference $REF_NAME (already exist)"
fi

for mode in light heavy; do
    for p in $WORKERS_LIST; do
        tag=$(printf "%02d" "$p")

        bench "$EXP" "${mode}_ray_p${tag}" \
            --backend ray \
            --workers "$p" \
            --mode "$mode" \
            --manifest "$(manifest "$DATASET")" \
            --max-shards "$MAX_SHARDS" \
            --reference "$REF_FILE"
    done
done
