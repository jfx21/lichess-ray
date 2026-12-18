#!/bin/bash -l
#SBATCH --job-name=lichess-prep
#SBATCH --partition=plgrid
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=16
#SBATCH --mem=32G
#SBATCH --time=03:00:00
#SBATCH --output=logs/prep_%j.out

set -euo pipefail

module load python/3.11.3-gcccore-12.3.0
source "${SCRATCH}/venvs/lichess-ray/bin/activate"

export BENCH_ENV=slurm
export DATA_DIR="${DATA_DIR:-${SCRATCH}/lichess_data}"
MONTHS="${MONTHS:-2013-01 2015-01 2016-01 2017-01 2018-01}"

for month in $MONTHS; do
    if [[ ! -f "${DATA_DIR}/shards/${month}/manifest.json" ]]; then
        python -m src.importer \
            --month "${month}" \
            --raw-dir "${DATA_DIR}/raw" \
            --output-dir "${DATA_DIR}/shards/${month}" \
            --games-per-shard 10000
    fi
done

for g in 1000 10000 50000 100000; do
    if [[ ! -f "${DATA_DIR}/shards/2015-01_g${g}/manifest.json" ]]; then
        python -m src.importer \
            --input "${DATA_DIR}/raw/lichess_db_standard_rated_2015-01.pgn.zst" \
            --output-dir "${DATA_DIR}/shards/2015-01_g${g}" \
            --games-per-shard "${g}"
    fi
done

WORKERS="${SLURM_CPUS_PER_TASK}" MONTHS="${MONTHS}" bash experiments/run_ref.sh
