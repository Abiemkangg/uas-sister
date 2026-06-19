# publisher/Dockerfile
FROM python:3.11-slim AS base

WORKDIR /app

RUN adduser --system --no-create-home --group appuser

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/

RUN chown -R appuser:appuser /app
USER appuser

CMD ["python", "-m", "app.main"]
