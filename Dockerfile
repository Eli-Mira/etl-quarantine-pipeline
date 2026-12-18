FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install .

COPY data ./data

RUN useradd --create-home --uid 10001 appuser \
    && mkdir -p /app/artifacts /app/state \
    && chown -R appuser:appuser /app

USER appuser

ENV PIPELINE_DB_PATH=/app/state/pipeline.duckdb \
    PIPELINE_ARTIFACT_DIR=/app/artifacts \
    PIPELINE_CONTRACT_PATH=/app/data/contracts/orders.json

ENTRYPOINT ["python", "-m", "pipeline"]
CMD ["--help"]
