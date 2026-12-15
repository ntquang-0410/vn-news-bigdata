# Lakehouse Crawler (VnExpress / Tuổi Trẻ / Dân trí)

Container crawler duy nhất cho **Vietnam News Data Lakehouse**, ghi dữ liệu thô
theo schema chuẩn vào Kafka (`vn_news_raw`) và Parquet Snappy trên RustFS.

## File

| File | Vai trò |
|---|---|
| `Dockerfile` | Image `python:3.11-slim`, `PYTHONUNBUFFERED=1` |
| `requirements.txt` | Thư viện ghim phiên bản |
| `config.py` | Env, schema 9 trường, RSS/Sitemap/Category của 3 báo |
| `storage.py` | SQLite checkpoint, Parquet + RustFS (boto3), Kafka producer |
| `scraper.py` | Async fetch RSS/Sitemap/Category + `raw_html`, rate-limit, retry |
| `main.py` | Entrypoint 3 chế độ `rss`, `backfill`, `replay` |

## Biến môi trường

| Biến | Mặc định |
|---|---|
| `KAFKA_BROKER` | `kafka:9092` |
| `KAFKA_TOPIC` | `vn_news_raw` |
| `S3_ENDPOINT` | `http://rustfs:9000` |
| `S3_ACCESS_KEY` | `lakehouse_admin` |
| `S3_SECRET_KEY` | `lakehouse_secret_2026` |
| `S3_BUCKET` | `lakehouse` |
| `STATE_DB_PATH` | `/workspace/state/seen_urls.db` |
| `BACKFILL_CACHE_DIR` | `/workspace/backfill_cache` |

## Chạy bằng Docker Compose

```yaml
services:
  crawler:
    build: ./crawler
    container_name: crawler
    environment:
      KAFKA_BROKER: kafka:9092
      KAFKA_TOPIC: vn_news_raw
      S3_ENDPOINT: http://rustfs:9000
      S3_ACCESS_KEY: lakehouse_admin
      S3_SECRET_KEY: lakehouse_secret_2026
      S3_BUCKET: lakehouse
    volumes:
      - crawler_workspace:/workspace
    restart: unless-stopped
```

## 3 chế độ

```bash
# 1. RSS (mặc định khi container khởi động)
docker exec -it crawler python main.py --mode rss --interval 60 --once

# 2. Backfill lịch sử -> Parquet trên RustFS
docker exec -it crawler python main.py --mode backfill --limit 300 --batch-size 100

# 3. Replay tạo burst Kafka
docker exec -it crawler python main.py --mode replay --count 1000 --rate 200
```

## Schema (9 cột string)

`article_id` (SHA-256 của `url`), `url`, `source`, `title`,
`published_at_raw`, `category_raw`, `raw_html`, `crawled_at` (ISO-8601 +07:00),
`ingest_mode` (`backfill` | `rss` | `replay`).

Parquet được ghi Snappy tại:
`bronze/backfill/source=<source>/batch_<YYYYMMDD_HHMMSS>_<idx>.parquet`
và mirror local tại `/workspace/backfill_cache/`.

## Ghi chú

- VnExpress chặn child sitemap với client thường → crawler tự fallback sang
  phân trang category (`-p2`, `-p3`, ...).
- Tuổi Trẻ dùng sitemap `sitemaps/index.rss`; Dân trí dùng `sitemap.xml`
  (các file `sitemaps/article-YYYY-MM-DD.xml`).
- Rate limit mặc định 2 request/giây/domain, timeout 15s, retry 3 lần
  exponential backoff; có thể chỉnh qua `REQUEST_RATE_PER_DOMAIN`,
  `REQUEST_TIMEOUT`, `REQUEST_RETRIES`.


## Chạy local không cần Docker

Từ root repo, cấu hình file `.env` (xem `.env.example`), cài dependencies và dùng
`crawler/main.py` trực tiếp:

```bash
pip install -r requirements.txt
cp .env.example .env
python crawler/main.py --mode rss --interval 60 --once
```

Các biến `KAFKA_*`, `S3_*`, `STATE_DB_PATH`, `BACKFILL_CACHE_DIR` có thể đặt trong
`.env` hoặc truyền qua `docker compose` environment.
