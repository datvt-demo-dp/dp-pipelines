# Ingestion image: every dlt pipeline.
#
# One image, one entry point. Each pipeline has its own task definition, for its
# own settings and secrets, but they all run this image: a new pipeline needs no
# new one, and anything Airflow runs can be reproduced with `docker run`.
#
# Both stages start from the uv image on GHCR: Docker's own
# `python:3.12-slim-bookworm` with uv added. Docker Hub and the AWS public ECR
# mirror both limit anonymous pulls, and GitHub's hosted runners share those
# limits, so builds failed there with "toomanyrequests". Python and Debian fixes
# arrive only when this tag is raised.
FROM ghcr.io/astral-sh/uv:0.9.9-python3.12-bookworm-slim AS base


FROM base AS builder

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

# `dlt-source-pg-replication` is pinned to a git tag, and the uv image carries no
# git -- `uv sync` fails in the builder without this. Builder stage only: the
# runtime stage below starts again from `base` and never sees it.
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


FROM base AS runtime

# libpq is what psycopg2 links against for the replication connection.
RUN apt-get update \
    && apt-get install --no-install-recommends -y libpq5 ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    # dlt keeps its working directory here: the container runs as a user that
    # cannot write to /app.
    DLT_DATA_DIR=/tmp/dlt

COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --from=builder --chown=app:app /app/src /app/src

WORKDIR /app
USER app

HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
    CMD ["dataplatform", "check-config"]

ENTRYPOINT []
CMD ["dataplatform", "--help"]
