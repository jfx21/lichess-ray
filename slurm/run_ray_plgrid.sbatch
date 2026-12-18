#!/bin/bash -l
#SBATCH --job-name=lichess-ray
#SBATCH --partition=plgrid
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=48
#SBATCH --mem=160G
#SBATCH --time=02:00:00
#SBATCH --output=logs/ray_%j.out

set -euo pipefail

module load python/3.11.3-gcccore-12.3.0
source "${SCRATCH}/venvs/lichess-ray/bin/activate"

export BENCH_ENV="${BENCH_ENV:-slurm}"
EXPERIMENT="${EXPERIMENT:-E2}"
DATASET="${DATASET:-2016-01}"
MODE="${MODE:-light}"
AGG="${AGG:-partial}"
RUNS="${RUNS:-3}"
WARMUP="${WARMUP:-1}"
DEDICATED_HEAD="${DEDICATED_HEAD:-0}"
MAX_SHARDS="${MAX_SHARDS:-}"
NO_PARQUET="${NO_PARQUET:-0}"

DATA_DIR="${DATA_DIR:-${SCRATCH}/lichess_data}"
MANIFEST="${MANIFEST:-${DATA_DIR}/shards/${DATASET}/manifest.json}"
REFERENCE="${REFERENCE:-${DATA_DIR}/reference/${DATASET}/run_1/aggregates.json}"
OUT_ROOT="${OUT_DIR:-${SCRATCH}/lichess_outputs/${BENCH_ENV}}"
RAY_TMP_DIR="/tmp/ray_${SLURM_JOB_ID}"

nodes=$(scontrol show hostnames "${SLURM_JOB_NODELIST}")
readarray -t nodes_array <<< "${nodes}"
num_nodes="${#nodes_array[@]}"
head_node_ip=$(hostname --ip-address | tr ' ' '\n' | grep -E '^[0-9]+\.' | head -n 1)
port=$((6379 + (SLURM_JOB_ID % 1000)))
ip_head="${head_node_ip}:${port}"

if (( num_nodes == 1 )) || (( DEDICATED_HEAD == 0 )); then
    head_cpus="${SLURM_CPUS_PER_TASK}"
    expected_cpus=$((num_nodes * SLURM_CPUS_PER_TASK))
else
    head_cpus=0
    expected_cpus=$(((num_nodes - 1) * SLURM_CPUS_PER_TASK))
fi

MAX_IN_FLIGHT="${MAX_IN_FLIGHT:-$((expected_cpus * 2))}"
LABEL="${LABEL:-plgrid_${DATASET}_${num_nodes}n_${expected_cpus}c}"
RUN_OUT_DIR="${OUT_ROOT}/${EXPERIMENT}/${LABEL}"

if [[ -f "${RUN_OUT_DIR}/summary.csv" ]]; then
    echo "[skip] ${EXPERIMENT}/${LABEL} (already measured)"
    exit 0
fi

mkdir -p "${RUN_OUT_DIR}" "${RAY_TMP_DIR}" logs
WORKER_PIDS=()

cleanup() {
    ray stop --force >/dev/null 2>&1 || true
    if (( ${#WORKER_PIDS[@]} > 0 )); then
        kill "${WORKER_PIDS[@]}" 2>/dev/null || true
        wait "${WORKER_PIDS[@]}" 2>/dev/null || true
    fi
    rm -rf "${RAY_TMP_DIR}"
}
trap cleanup EXIT

ray start --head \
    --node-ip-address="${head_node_ip}" \
    --port="${port}" \
    --num-cpus="${head_cpus}" \
    --temp-dir="${RAY_TMP_DIR}" \
    --disable-usage-stats

for ((i = 1; i < num_nodes; i++)); do
    node_i="${nodes_array[$i]}"
    srun --nodes=1 --ntasks=1 -w "${node_i}" \
        ray start --address="${ip_head}" \
        --num-cpus="${SLURM_CPUS_PER_TASK}" \
        --temp-dir="${RAY_TMP_DIR}" \
        --disable-usage-stats \
        --block &
    WORKER_PIDS+=("$!")
done

export RAY_ADDRESS="${ip_head}"

python -u - "${expected_cpus}" "${num_nodes}" <<'PY'
import sys
import time
import ray

expected_cpus = float(sys.argv[1])
expected_nodes = int(sys.argv[2])
ray.init(address="auto", ignore_reinit_error=True)

deadline = time.time() + 120
while time.time() < deadline:
    alive = sum(1 for n in ray.nodes() if n.get("Alive"))
    cpus = ray.cluster_resources().get("CPU", 0.0)
    if alive >= expected_nodes and cpus >= expected_cpus:
        print(f"Ray ready: nodes={alive} cpus={int(cpus)}")
        ray.shutdown()
        sys.exit(0)
    time.sleep(2)

print(
    f"Timeout waiting for Ray cluster: expected nodes={expected_nodes} cpus={int(expected_cpus)}",
    file=sys.stderr,
)
ray.shutdown()
sys.exit(1)
PY

EXTRA_ARGS=()
if [[ -n "${MAX_SHARDS}" ]]; then
    EXTRA_ARGS+=(--max-shards "${MAX_SHARDS}")
fi
if [[ "${NO_PARQUET}" == "1" ]]; then
    EXTRA_ARGS+=(--no-parquet)
fi
if [[ -f "${REFERENCE}" && -z "${MAX_SHARDS}" ]]; then
    EXTRA_ARGS+=(--reference "${REFERENCE}")
fi

python -u experiments/run_benchmarks.py \
    --experiment "${EXPERIMENT}" \
    --label "${LABEL}" \
    --env "${BENCH_ENV}" \
    --backend ray \
    --workers "${expected_cpus}" \
    --max-in-flight "${MAX_IN_FLIGHT}" \
    --mode "${MODE}" \
    --agg "${AGG}" \
    --manifest "${MANIFEST}" \
    --output-dir "${RUN_OUT_DIR}" \
    --runs "${RUNS}" \
    --warmup "${WARMUP}" \
    "${EXTRA_ARGS[@]}"
