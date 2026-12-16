# Mock advertising API: stands in for a Meta/Google-Ads-style reporting API.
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

WORKDIR /app

COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-install-project --no-dev --extra api

COPY src ./src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --extra api


FROM public.ecr.aws/docker/library/python:3.12-slim-bookworm AS runtime

RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin app

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY --from=builder --chown=app:app /app/.venv /app/.venv
COPY --from=builder --chown=app:app /app/src /app/src

WORKDIR /app
USER app
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=5 \
    CMD curl -fsS http://localhost:8080/healthz || exit 1

CMD ["uvicorn", "dataplatform.mock_ads_api.app:app", \
     "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
