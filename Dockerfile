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

# The sampler is started as a thread inside the web process; a separate
# `sampler` service can share the same SQLite file if desired.
CMD ["python", "-m", "clockwatch.web"]
