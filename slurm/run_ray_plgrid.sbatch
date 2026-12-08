#!/bin/bash -l
#SBATCH --job-name=lichess-ray
#SBATCH --nodes=4
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=48
#SBATCH --mem=160G
#SBATCH --time=02:00:00
#SBATCH --partition=plgrid
#SBATCH --output=logs/ray_%j.out

set -euo pipefail

module load GCCcore/12.3.0 Python/3.11.3
source "$SCRATCH/venvs/lichess-ray/bin/activate"

export DATA_DIR="$SCRATCH/lichess_data"
export OUT_DIR="$SCRATCH/lichess_outputs/${SLURM_JOB_ID}"
mkdir -p "$OUT_DIR" logs

nodes=$(scontrol show hostnames "$SLURM_JOB_NODELIST")
nodes_array=($nodes)
head_node=${nodes_array[0]}
head_node_ip=$(srun --nodes=1 --ntasks=1 -w "$head_node" hostname --ip-address | awk '{print $1}')
port=6379
ip_head="${head_node_ip}:${port}"

srun --nodes=1 --ntasks=1 -w "$head_node" \
    ray start --head --node-ip-address="$head_node_ip" --port=$port \
    --num-cpus=0 --block &
sleep 10

worker_num=$((SLURM_JOB_NUM_NODES - 1))
for ((i = 1; i <= worker_num; i++)); do
    node_i=${nodes_array[$i]}
    srun --nodes=1 --ntasks=1 -w "$node_i" \
        ray start --address "$ip_head" \
        --num-cpus="${SLURM_CPUS_PER_TASK}" --block &
    sleep 3
done

export RAY_ADDRESS="$ip_head"
python -u experiments/run_benchmarks.py \
    --experiment E2 \
    --manifest "$DATA_DIR/shards/2018-01/manifest.json" \
    --output-dir "$OUT_DIR" \
    --runs 3 \
    --warmup 1

ray stop
