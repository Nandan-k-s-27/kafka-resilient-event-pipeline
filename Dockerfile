# One image for the core consumer, every cloud sink and the CLIs:
#   docker run kafka-resilient-event-pipeline sink snowflake --mode kafka --metrics-port 9108
FROM python:3.12-slim

WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
COPY src src
COPY schemas schemas

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN useradd --uid 10001 pipeline
USER 10001

EXPOSE 9108
# Turns unhealthy if the consumer loop hangs. Expects --metrics-port 9108.
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:9108/healthz', timeout=4)"]
ENTRYPOINT ["python", "src/cli/pipeline_cli.py"]
CMD ["--help"]
