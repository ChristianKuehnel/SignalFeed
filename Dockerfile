# syntax=docker/dockerfile:1
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1

# Unprivileged user shared with common rootless-Podman keep-id mappings.
RUN groupadd --gid 1000 signalfeed \
 && useradd --uid 1000 --gid signalfeed --create-home --shell /usr/sbin/nologin signalfeed

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir .

# Persistent locations (mount these as volumes).
RUN mkdir -p /config /data /output \
 && chown -R signalfeed:signalfeed /config /data /output /app
VOLUME ["/config", "/data", "/output"]

USER signalfeed
ENV CONFIG_PATH=/config/config.yaml \
    DATA_DIR=/data \
    OUTPUT_DIR=/output \
    HTTP_HOST=0.0.0.0

EXPOSE 8080
HEALTHCHECK --interval=60s --timeout=5s --start-period=30s \
  CMD python -c "import os,urllib.request as u; \
 p=int(os.environ.get('HTTP_PORT','8080') or 8080); \
u.urlopen(f'http://127.0.0.1:{p}/health', timeout=3) if p else None"

CMD ["signalfeed", "run"]
