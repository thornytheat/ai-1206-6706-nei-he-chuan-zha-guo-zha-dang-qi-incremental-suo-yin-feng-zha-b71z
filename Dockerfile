FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    BLI_HOST=0.0.0.0 \
    BLI_PORT=8000 \
    BLI_DB_PATH=/app/data/barge_lock_index.sqlite3 \
    BLI_CONFIG_DIR=/app/configs \
    BLI_EXPORT_DIR=/app/data/vouchers

WORKDIR /app

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY docs ./docs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /app/data/vouchers

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)" || exit 1

CMD ["python3", "-m", "barge_lock_index.server"]
