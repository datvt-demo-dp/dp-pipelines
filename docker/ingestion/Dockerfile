# Ingestion image: every dlt pipeline and the application-database simulator.
#
# One image, one entry point. Airflow overrides only the container command, so a
# new pipeline needs no new image and no new task definition, and anything
# Airflow runs can be reproduced by hand with the same `docker run`.
FROM ghcr.io/astral-sh/uv:0.9.9-python3.12-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Dependencies first, so a source-only change does not reinstall the world.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-install-project --no-dev --extra seeder

COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --extra seeder


FROM python:3.12-slim-bookworm AS runtime

# libpq is what psycopg2 links against for the replication connection.
RUN apt-get update \
    && apt-get install --no-install-recommends -y libpq5 ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    # dlt keeps its working directory here so the task runs with a read-only
    # root filesystem; /tmp is the only writable mount it needs.
    DLT_DATA_DIR=/tmp/dlt

COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --from=builder --chown=app:app /app/src /app/src

WORKDIR /app
USER app

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD ["dataplatform", "check-config"]

ENTRYPOINT []
CMD ["dataplatform", "--help"]
