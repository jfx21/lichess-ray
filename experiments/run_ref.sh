#!/usr/bin/env bash
source "$(dirname "$0")/common.sh"

MONTHS="${MONTHS:-2013-01 2015-01 2016-01 2017-01}"
WORKERS="${WORKERS:-12}"

for month in $MONTHS; do
    out="$DATA_DIR/reference/$month"
    if [[ -f "$out/run_1/aggregates.json" ]]; then
        echo "[skip] REF/$month (already measured)"
        continue
    fi
    echo "[run]  REF/$month  $(date +%T)"
    "${PY[@]}" experiments/run_benchmarks.py \
        --experiment REF --label "ref_$month" --env "$BENCH_ENV" \
        --backend mp --workers "$WORKERS" \
        --manifest "$(manifest "$month")" \
        --runs 1 --warmup 0 --keep-parquet --output-dir "$out" 2>&1 | grep -E "run=" | sed 's/^/       /'
done
