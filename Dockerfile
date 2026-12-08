FROM rayproject/ray:2.40.0-py311

COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /usr/local/bin/uv

USER root
WORKDIR /app
COPY pyproject.toml uv.lock* ./
COPY src ./src
RUN chown -R "$(id -u ray):$(id -g ray)" /app

USER ray
RUN uv pip install --python "$(which python)" --no-cache -e .

COPY experiments ./experiments
COPY config ./config