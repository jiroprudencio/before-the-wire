# syntax=docker/dockerfile:1
FROM ghcr.io/astral-sh/uv:0.13.12@sha256:9a080616fc96583cc7014041433121eec66b0e00d255a25b4d9ba81397716fbb AS uv
FROM cgr.dev/chainguard/python@sha256:ef6eef15e1808d37277091a68a08bab6ef56c3b505899b9a58d50300d948c0ee

USER 0
WORKDIR /app
ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY pyproject.toml uv.lock ./
RUN --mount=from=uv,source=/uv,target=/uv \
    ["/uv", "sync", "--locked", "--no-dev", "--no-install-project", "--no-cache", "--no-python-downloads", "--python", "/usr/bin/python"]

COPY app.py wire_cloud.py ./
COPY btw/ ./btw/
COPY static/ ./static/
COPY cloud/smoke.py cloud/06-investigate.sql ./cloud/

RUN ["/usr/bin/python", "-c", "import os; os.mkdir('.state'); os.chown('.state', 10001, 10001); os.chmod('.state', 0o770)"]
USER 10001:10001
EXPOSE 8020
ENTRYPOINT ["/app/.venv/bin/python"]
CMD ["-m", "uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8020"]
