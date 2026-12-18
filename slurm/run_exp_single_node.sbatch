#!/bin/bash -l
#SBATCH --job-name=lichess-exp
#SBATCH --partition=plgrid
#SBATCH --nodes=1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=48
#SBATCH --mem=160G
#SBATCH --time=06:00:00
#SBATCH --output=logs/exp_%x_%j.out

set -euo pipefail

module load python/3.11.3-gcccore-12.3.0
source "${SCRATCH}/venvs/lichess-ray/bin/activate"

export BENCH_ENV=slurm
export DATA_DIR="${DATA_DIR:-${SCRATCH}/lichess_data}"
export OUT_DIR="${OUT_DIR:-${SCRATCH}/lichess_outputs/slurm}"
export RAY_TMPDIR="/tmp/ray_${SLURM_JOB_ID}"
unset RAY_ADDRESS

mkdir -p "${OUT_DIR}" "${RAY_TMPDIR}" logs
trap 'rm -rf "${RAY_TMPDIR}"' EXIT

SCRIPT="${SCRIPT:?Set SCRIPT=experiments/run_e1.sh}"
bash "${SCRIPT}"
