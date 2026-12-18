#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

BENCH_ENV="${BENCH_ENV:-native}"
RUNS="${RUNS:-3}"
WARMUP="${WARMUP:-1}"

if [[ "$BENCH_ENV" == "docker" ]]; then
    DATA_DIR="/data"
    OUT_DIR="/app/results/docker"
    HOST_OUT_DIR="results/docker"
    PY=(docker compose exec -T -e RAY_ADDRESS=auto -e BENCH_ENV=docker ray-head python)
elif [[ "$BENCH_ENV" == "slurm" ]]; then
    DATA_DIR="${DATA_DIR:-${SCRATCH}/lichess_data}"
    OUT_DIR="${OUT_DIR:-${SCRATCH}/lichess_outputs/slurm}"
    HOST_OUT_DIR="$OUT_DIR"
    PY=(python)
else
    DATA_DIR="${DATA_DIR:-data}"
    OUT_DIR="${OUT_DIR:-results/native}"
    HOST_OUT_DIR="$OUT_DIR"
    PY=(uv run python)
fi

manifest()  { echo "$DATA_DIR/shards/$1/manifest.json"; }
zst()       { echo "$DATA_DIR/raw/lichess_db_standard_rated_$1.pgn.zst"; }
reference() { echo "$DATA_DIR/reference/$1/run_1/aggregates.json"; }

bench() {
    local exp="$1" label="$2"
    shift 2
    local host_out="$HOST_OUT_DIR/$exp/$label"
    if [[ -f "$host_out/summary.csv" ]]; then
        echo "[skip] $exp/$label (already measured)"
        return 0
    fi
    mkdir -p "$host_out"
    echo "[run]  $exp/$label  $(date +%T)"

    set +e +o pipefail
    "${PY[@]}" experiments/run_benchmarks.py \
        --experiment "$exp" --label "$label" --env "$BENCH_ENV" \
        --runs "$RUNS" --warmup "$WARMUP" \
        --output-dir "$OUT_DIR/$exp/$label" "$@" 2>&1 \
        | tee "$host_out/log.txt" | grep --line-buffered -E "run=|median=" | sed 's/^/       /'
    local status=${PIPESTATUS[0]}
    set -e -o pipefail

    if (( status != 0 )); then
        echo "[ERROR] $exp/$label - details in $host_out/log.txt"
        tail -n 5 "$host_out/log.txt" | sed 's/^/       /'
    fi
}
