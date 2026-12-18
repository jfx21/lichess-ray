#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

EXP=E2
DATASET="${DATASET:-2016-01}"
WORKERS_LIST="${WORKERS_LIST:-1 2 4 6 8 10 12 14}"

ARGS=(--manifest "$(manifest "$DATASET")" --reference "$(reference "$DATASET")")

for p in $WORKERS_LIST; do
    tag=$(printf "%02d" "$p")
    bench "$EXP" "ray_p$tag" --backend ray --workers "$p" "${ARGS[@]}"
    if [[ "${RUN_MP:-1}" == "1" ]]; then
        bench "$EXP" "mp_p$tag"  --backend mp  --workers "$p" "${ARGS[@]}"
    fi
done
