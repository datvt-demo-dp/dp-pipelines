# Ingestion image: every dlt pipeline.
#
# One image, one entry point. Airflow overrides only the container command, so a
# new pipeline needs no new image and no new task definition, and anything
# Airflow runs can be reproduced by hand with the same `docker run`.
# Base images come from the AWS public ECR mirror of Docker Hub's official
# library, not from Docker Hub itself. Docker Hub rate-limits anonymous pulls by
# IP, GitHub's hosted runners share a pool of them, and the result is a 429 or a
# bare "401 Unauthorized: incorrect username or password" on a public image --
# which failed every image job on the first few runs. The mirror needs no
# credentials and is the same digest.
FROM ghcr.io/astral-sh/uv:0.9.9-python3.12-bookworm-slim AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

# `dlt-source-pg-replication` is pinned to a git tag, and the uv image carries no
# git -- `uv sync` fails in the builder without this. Builder stage only: the
# runtime image below starts from a clean base and never sees it.
RUN apt-get update \
    && apt-get install --no-install-recommends -y git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependencies first, so a source-only change does not reinstall the world.
COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-install-project --no-dev

COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev


FROM public.ecr.aws/docker/library/python:3.12-slim-bookworm AS runtime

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
