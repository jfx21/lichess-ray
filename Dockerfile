FROM rayproject/ray:2.40.0-py311

COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /usr/local/bin/uv

WORKDIR /app

COPY pyproject.toml uv.lock* ./
COPY src ./src

RUN uv pip install --python "$(which python)" --no-cache -e .

COPY experiments ./experiments
COPY config ./config
