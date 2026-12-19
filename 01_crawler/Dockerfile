FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Asia/Ho_Chi_Minh \
    PYTHONPATH=/app

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/crawler/requirements.txt
RUN pip install --no-cache-dir -r /app/crawler/requirements.txt

COPY . /app/crawler
# Cho phép `docker exec ... python main.py ...` đúng như AGENTS.md
RUN printf 'from crawler.main import main\nraise SystemExit(main())\n' > /app/main.py \
    && mkdir -p /workspace/state /workspace/backfill_cache /workspace/lakehouse_local /data

CMD ["python", "-m", "crawler.main"]
