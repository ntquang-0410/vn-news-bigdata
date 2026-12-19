# Lớp 1 — Ingestion (Crawler & Packer + Kafka Local)

Đây là Lớp 1 của Vietnam News AI-Ready Lakehouse: nguồn tin → Crawler & Packer
(4 mode) → Apache Kafka 4.4.0 KRaft local → Spark (Lớp 2) / ADLS Gen2.

## Cấu trúc

```text
layer1_ingestion/
├── crawler/              # Container Python Crawler & Packer (4 mode)
│   ├── main.py           # single | rss | backfill (Packer) | replay
│   ├── compact.py        # JSON compact ~20KB, global_article_id
│   ├── packer.py         # archive USB/Drive -> Parquet 1.000 bài/file
│   ├── adls_storage.py   # ADLS Gen2 (azure-storage-file-datalake) + local/S3 fallback
│   ├── storage.py        # SeenStore SQLite, Kafka producer, legacy S3
│   ├── scraper.py        # RSS/Sitemap/Category async fetch
│   ├── extractor.py      # parse HTML -> article/images/tags/...
│   └── Dockerfile
└── docker-compose.yml    # Kafka 4.4.0 KRaft (:9092) + crawler + Kafka UI (:8080, profile ui)
```

Phần local archive/Drive collector cũ (`scripts/`, `run.py`, `crawl_categories.py`)
được giữ nguyên để vận hành kho USB/Drive; package `crawler/` ở root chỉ là shim
tương thích trỏ về `layer1_ingestion/crawler/`.

## 4 chế độ của Crawler & Packer

```bash
# 1. Cào nóng 1 link bất kỳ (RAM-only, không ghi USB) -> Kafka
python -m crawler.main --mode single --url "https://vnexpress.net/..."
# hoặc chạy từ root repo:
PYTHONPATH=layer1_ingestion python3 -m crawler.main --mode single --url "..."

# 2. RSS live -> JSON compact ~20KB gzip -> Kafka
python -m crawler.main --mode rss --interval 60 --once

# 3. Backfill Packer: USB/Drive -> 1 Parquet/1.000 bài -> ADLS Gen2 bronze/backfill/
python -m crawler.main --mode backfill --input /data/VN_News --batch-size 1000

# 4. Replay Parquet -> Kafka (demo nghẽn)
python -m crawler.main --mode replay --count 5000 --rate 200
```

Mỗi record live/replay có:

```json
{
  "schema_version": 1,
  "global_article_id": "vnexpress_5147912",
  "source_article_id": "5147912",
  "source": "vnexpress",
  "category": {"source": "vnexpress", "name": "Thời sự", "slug": "thoi-su", "url": "..."},
  "title": "...",
  "sapo": "...",
  "published_at": "...",
  "thumbnail_url": "...",
  "images": [{"src": "...", "caption": "...", "credit": "..."}],
  "comments_summary": {"total": 10, "reply_total": 2},
  "ingest_mode": "single"
}
```

## Chạy Kafka local

```bash
cd layer1_ingestion
docker compose up -d                 # Kafka :9092 + crawler container
docker compose up -d kafka           # chỉ Kafka :9092
docker compose --profile ui up -d    # kèm Kafka UI http://localhost:8080
```

- Topic: `vn_news_raw` (crawler tự tạo nếu chưa có)
- Key: `global_article_id`
- Compression: gzip, `max_request_size=5MB`
- Host chạy crawler trực tiếp dùng `KAFKA_BROKER=localhost:9092`; container dùng `kafka:9092`.

## Cấu hình ADLS Gen2 (Lớp 1 backfill)

Thêm vào `.env`:

```bash
STORAGE_BACKEND=auto            # auto -> adls nếu có credentials, ngược lại local mirror
ADLS_CONNECTION_STRING="..."    # hoặc ADLS_ACCOUNT_NAME + ADLS_ACCOUNT_KEY
ADLS_FILESYSTEM=lakehouse
ADLS_BACKFILL_PREFIX=bronze/backfill
ADLS_LOCAL_ROOT=/workspace/lakehouse_local
# ADLS_LOCAL_ROOT=./.lakehouse_local  # khi chạy host không có Azure
```

Khi chưa cấu hình Azure, `STORAGE_BACKEND=auto` sẽ ghi mirror local vào
`ADLS_LOCAL_ROOT/bronze/backfill/` để test toàn bộ luồng Packer → Replay.

## Tương thích code cũ

Package gốc `crawler/` được giữ làm shim trỏ tới `layer1_ingestion/crawler/`,
nên các lệnh local crawler/Drive (`run.py`, `crawl_categories.py`, `scripts/*`,
tests) vẫn chạy bình thường.
