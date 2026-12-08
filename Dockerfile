FROM python:3.11-slim

WORKDIR /app

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    APP_DATA_DIR=/tmp/coldchain_drift_guard_data

COPY requirements.txt pyproject.toml README.md ./
COPY configs/ ./configs/
COPY fixtures/ ./fixtures/
COPY docs/ ./docs/
COPY src/ ./src/
COPY tests/ ./tests/

EXPOSE 8000

CMD ["python3", "-m", "coldchain_drift_guard.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
