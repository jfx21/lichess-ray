#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

EXP=E6
DATASET="${DATASET:-2015-01}"
WORKERS="${WORKERS:-12}"
STRATEGIES="${STRATEGIES:-driver partial actor tree}"

for agg in $STRATEGIES; do
    bench "$EXP" "${agg}_$DATASET" --backend ray --workers "$WORKERS" --agg "$agg" \
        --manifest "$(manifest $DATASET)" --reference "$(reference $DATASET)"
done
