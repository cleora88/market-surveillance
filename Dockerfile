FROM python:3.12.12-slim
WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir --timeout 120 --retries 10 -r requirements.lock
COPY . .
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app DAGSTER_HOME=/var/dagster
CMD ["python", "-m", "market", "collector"]
