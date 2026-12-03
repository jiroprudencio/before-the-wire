# syntax=docker/dockerfile:1
FROM ghcr.io/astral-sh/uv:0.13.12 AS uv
FROM python:3.12-slim-bookworm

WORKDIR /app
ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY pyproject.toml uv.lock ./
RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
    uv sync --locked --no-dev --no-install-project --no-cache --python /usr/local/bin/python

COPY app.py wire_cloud.py ./
COPY btw/ ./btw/
COPY static/ ./static/
COPY cloud/smoke.py cloud/06-investigate.sql ./cloud/

RUN groupadd --gid 10001 wire \
    && useradd --uid 10001 --gid wire --no-create-home wire \
    && install -d -m 0770 -o wire -g wire /app/.state
USER wire
EXPOSE 8020
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8020"]
