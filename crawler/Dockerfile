FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Asia/Ho_Chi_Minh

WORKDIR /app

# Chỉ cần ca-certificates cho HTTPS; các thư viện còn lại đều có wheel sẵn.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY config.py storage.py scraper.py main.py dotenv.py ./

RUN mkdir -p /workspace/state /workspace/backfill_cache

CMD ["python", "main.py"]
