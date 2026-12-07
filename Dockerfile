FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    SILO_DB_PATH=/var/lib/silo/hopper_index.sqlite3 \
    SILO_POLICY_PATH=/app/configs/silo_policy.json \
    SILO_SEED_PATH=/app/configs/hopper_seed.json \
    SILO_LEDGER_EXPORT_DIR=/var/lib/silo/exports

WORKDIR /app

COPY pyproject.toml requirements.txt README.md ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /var/lib/silo/exports

EXPOSE 8000

CMD ["python3", "-m", "silo_hopper_index.cli", "serve", "--host", "0.0.0.0", "--port", "8000"]
