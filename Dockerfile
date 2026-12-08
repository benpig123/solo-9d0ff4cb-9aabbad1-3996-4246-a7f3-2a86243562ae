FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    CLOCKWATCH_DB=/data/clockwatch.sqlite3 \
    CLOCKWATCH_THRESHOLD_MS=50 \
    CLOCKWATCH_INTERVAL_S=10

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY clockwatch ./clockwatch

RUN mkdir -p /data && useradd -u 10001 -r clockwatch && chown -R clockwatch /data
USER clockwatch
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status==200 else 1)"

# Default CMD runs the web app with an embedded periodic sampler thread.
# For the clean split topology use docker-compose.yml +
# docker-compose.split.yml with the `split` profile: the standalone `sampler`
# service then owns periodic sampling and CLOCKWATCH_EMBEDDED_SAMPLER=0 keeps
# the web process to the page and the "立即采样" route.  All paths share the
# atomic clockwatch.pipeline.ingest_sample flow and the same SQLite file.
CMD ["python", "-m", "clockwatch.web"]
