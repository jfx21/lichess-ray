#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

EXP=E4
DATASET=2015-01
WORKERS="${WORKERS:-12}"
GAMES_LIST="${GAMES_LIST:-1000 10000 50000 100000}"

for g in $GAMES_LIST; do
    tag=$(printf "%06d" "$g")
    bench "$EXP" "ray_g$tag" --backend ray --workers "$WORKERS" \
        --manifest "$(manifest ${DATASET}_g$g)" --reference "$(reference $DATASET)"
done
