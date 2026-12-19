# Layer 1 Crawler package

Package nằm tại `layer1_ingestion/crawler/`. Chạy dưới dạng module:

```bash
# Từ root repo
python3 -m crawler.main --help

# Hoặc thêm PYTHONPATH=layer1_ingestion rồi python -m crawler.main ...
```

> Package `crawler/` ở root repo chỉ là shim tương thích trỏ vào đây.

## 4 mode

| Mode | Chức năng | Lệnh mẫu |
|---|---|---|
| `single` | Cào nóng 1 URL trên RAM, không ghi USB, gửi JSON compact ~20KB vào Kafka | `python -m crawler.main --mode single --url "https://vnexpress.net/..."` |
| `rss` | Quét RSS lặp/1 vòng, gửi JSON compact vào Kafka | `python -m crawler.main --mode rss --interval 60 --once` |
| `backfill` | Packer: đọc archive USB/Drive → Parquet 1.000 bài/file → ADLS Gen2 `bronze/backfill/` (hoặc local mirror) | `python -m crawler.main --mode backfill --input /data/VN_News --batch-size 1000` |
| `replay` | Đọc Parquet local/remote → bắn lại Kafka theo rate | `python -m crawler.main --mode replay --count 5000 --rate 200` |

Thêm `--dry-run` để test không cần Kafka/upload thật.

## File chính

| File | Vai trò |
|---|---|
| `main.py` | Entrypoint 4 mode |
| `compact.py` | Tạo JSON compact, `global_article_id = <source>_<source_article_id>` |
| `packer.py` | Packer archive → Parquet Snappy (1.000 bài/file) |
| `adls_storage.py` | ADLS Gen2 (`azure-storage-file-datalake`) + local mirror + S3 legacy |
| `storage.py` | SQLite `seen_urls.db`, Kafka producer gzip, helper Parquet cũ |
| `scraper.py` | Async fetch RSS/Sitemap/Category |
| `extractor.py` | Parse HTML → article, blocks, images, tags, sections |
| `comments.py` / `fetcher.py` | Bình luận + HTTP client cho mode single/raw archive |

## Biến môi trường Layer 1

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `KAFKA_BROKER` | `kafka:9092` | Kafka local (host: `localhost:9092`) |
| `KAFKA_TOPIC` | `vn_news_raw` | Topic nhận JSON compact |
| `STORAGE_BACKEND` | `auto` | `auto / adls / local / s3` |
| `ADLS_CONNECTION_STRING` | rỗng | ADLS Gen2 connection string |
| `ADLS_ACCOUNT_NAME` / `ADLS_ACCOUNT_KEY` | rỗng | Thay thế connection string |
| `ADLS_FILESYSTEM` | `lakehouse` | Filesystem/container ADLS |
| `ADLS_BACKFILL_PREFIX` | `bronze/backfill` | Prefix cho Packer |
| `ADLS_LOCAL_ROOT` | `/workspace/lakehouse_local` | Mirror khi chưa có Azure |
| `BACKFILL_INPUT_DIR` | `/data/VN_News` | Archive USB/Drive mặc định cho Packer |
| `STATE_DB_PATH` | `/workspace/state/seen_urls.db` | SQLite chống trùng |
| `BACKFILL_CACHE_DIR` | `/workspace/backfill_cache` | Cache local Parquet |
