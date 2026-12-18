#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

EXP=E1
DATASET="${DATASET:-2016-01}"
WORKERS="${WORKERS:-12}"

ARGS=(--manifest "$(manifest "$DATASET")" --reference "$(reference "$DATASET")")

if [[ "${RUN_BASELINES:-1}" == "1" && "$BENCH_ENV" != "docker" ]]; then
    bench "$EXP" single           --backend single --workers 1          "${ARGS[@]}"
    bench "$EXP" "mp_w$WORKERS"   --backend mp     --workers "$WORKERS" "${ARGS[@]}"
fi
bench "$EXP" "ray_w$WORKERS"      --backend ray    --workers "$WORKERS" "${ARGS[@]}"
bench "$EXP" "ray_w${WORKERS}_noparquet" --backend ray --workers "$WORKERS" "${ARGS[@]}" --no-parquet
