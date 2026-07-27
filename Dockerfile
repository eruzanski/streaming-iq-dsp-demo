# syntax=docker/dockerfile:1.7

FROM python:3.14-slim-bookworm AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

FROM base AS builder

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN python -m pip install --upgrade pip \
 && python -m pip wheel --wheel-dir /wheels .

FROM base AS test

COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY tests ./tests
RUN python -m pip install --upgrade pip \
 && python -m pip install -e '.[dev]'
RUN ruff format --check . \
 && ruff check . \
 && mypy src \
 && pytest

FROM base AS runtime

RUN groupadd --gid 10001 app \
 && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin app \
 && mkdir -p /var/lib/iq-demo \
 && chown -R app:app /var/lib/iq-demo /app

COPY --from=builder /wheels /wheels
RUN python -m pip install /wheels/*.whl \
 && rm -rf /wheels

USER 10001:10001
VOLUME ["/var/lib/iq-demo"]

CMD ["python", "-m", "iq_streaming_demo"]
