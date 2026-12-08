#!/bin/bash -l
set -euo pipefail

module load python/3.11.3-gcccore-12.3.0

VENV_DIR="${SCRATCH}/venvs/lichess-ray"
mkdir -p "${SCRATCH}/venvs" "${SCRATCH}/lichess_data" "${SCRATCH}/lichess_outputs"

if ! command -v uv >/dev/null 2>&1; then
    curl -LsSf https://astral.sh/uv/install.sh | sh
    export PATH="${HOME}/.local/bin:${PATH}"
fi

uv venv --python "$(which python3)" "${VENV_DIR}"
source "${VENV_DIR}/bin/activate"
uv pip install --no-cache -e .
