FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /app/config /app/data /app/output

ENV PYTHONUNBUFFERED=1
ENV MALLOC_ARENA_MAX=2
EXPOSE 8080

CMD ["python", "main.py"]
