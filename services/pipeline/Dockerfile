FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY services/pipeline/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/pipeline/app /app/app
COPY services/pipeline/seed.py /app/seed.py
COPY scripts/generate_data.py /app/generate_data.py
COPY scripts/seed_postgres.py /app/seed_postgres.py
COPY contracts /app/contracts

RUN useradd -u 10001 -m pipeline \
    && mkdir -p /data/generated \
    && chown -R pipeline:pipeline /app /data/generated
USER pipeline

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=5 \
    CMD curl -fsS http://127.0.0.1:8000/health || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
