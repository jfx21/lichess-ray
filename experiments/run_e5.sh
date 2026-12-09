#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

EXP=E5
DATASET=2016-01
STREAM_WORKERS="${STREAM_WORKERS:-2 4 8 12}"
SHARD_WORKERS="${SHARD_WORKERS:-12}"
CHUNK_GAMES="${CHUNK_GAMES:-10000}"

REF=(--reference "$(reference $DATASET)")

bench "$EXP" "shards_p$(printf "%02d" "$SHARD_WORKERS")" --backend ray --workers "$SHARD_WORKERS" \
    --manifest "$(manifest $DATASET)" "${REF[@]}"

for p in $STREAM_WORKERS; do
    bench "$EXP" "stream_p$(printf "%02d" "$p")" --backend ray --workers "$p" \
        --input-mode stream --zst-input "$(zst $DATASET)" --chunk-games "$CHUNK_GAMES" "${REF[@]}"
done
