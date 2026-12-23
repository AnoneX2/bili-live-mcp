FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    BILI_MCP_TRANSPORT=streamable-http \
    BILI_MCP_HOST=0.0.0.0 \
    PORT=8766 \
    XASR_DOWNLOAD_SOURCE=huggingface \
    BILI_MCP_AUTO_DOWNLOAD_XASR=1

WORKDIR /app

# ffmpeg is required for live audio/video streams; curl is used for container HEALTHCHECK.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./requirements.txt
RUN python -m pip install --upgrade pip \
    && python -m pip install -r requirements.txt

COPY . .
RUN mkdir -p /app/data /app/logs

EXPOSE 8766
VOLUME ["/app/data", "/app/logs"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS http://127.0.0.1:${PORT:-8766}/healthz || exit 1

CMD ["python", "container_entrypoint.py"]
