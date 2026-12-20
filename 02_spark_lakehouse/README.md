# Lớp 2 — Storage & ELT (Spark 4.2.1 + Delta Lake 4.4.1 + ADLS Gen2)

Triển khai theo `AGENTS.md`:

| File | Vai trò |
|---|---|
| `Dockerfile` | Image mỏng dựa trên `apache/spark:4.2.1-python3`, cài `requirements.txt` |
| `requirements.txt` | `underthesea`, `qdrant-client`, `sentence-transformers`, `python-dotenv` |
| `spark_session.py` | `build_spark_session(app_name, local_mode=False)`: Delta 4.4.1 + ADLS Gen2 key từ env |
| `transforms.py` | Chuẩn hóa NFC/UTC+7, parse JSON compact → 4 bảng Silver, upsert Delta, rebuild 3 bảng Gold (TF-IDF bằng `underthesea` + `CountVectorizer` + `IDF`) |
| `qdrant_sync.py` | Tạo collection 384 chiều COSINE, nhúng `passage: {title}. {sapo}` bằng `intfloat/multilingual-e5-small`, point_id UUID5, payload 9 trường gọn |
| `backfill_bronze_to_silver.py` | Đọc Parquet `bronze/backfill/` → Silver → Gold (hỗ trợ `--local-path` để test local) |
| `pipeline_streaming_etl.py` | 1 job Structured Streaming `foreachBatch`: Kafka → `bronze/live_raw` → 4 Silver → Qdrant → Gold mỗi 5 batch (hoặc `GOLD_EVERY_BATCH=true`) |

## Dữ liệu Medallion

- `bronze/backfill/source=<source>/batch_*.parquet` (Packer Lớp 1)
- `bronze/live_raw/` (Delta: `global_article_id`, `raw_payload`, `ingest_mode`, `crawled_at`)
- `silver/articles/` (partition `published_date`, PK `global_article_id`)
- `silver/article_images/`, `silver/article_tags/`, `silver/article_comments/`
  - `comments_normalized[].id` → `comment_id`, giữ `author`, `parent_id`, `reply_count`, `likes`, `created_at`
- `gold/daily_metrics/`, `gold/top_engagement/` (kèm `thumbnail_url`), `gold/tfidf_keywords/`

## Lệnh chạy trong container Spark

```bash
# Build image lần đầu (hoặc docker compose up -d sẽ tự build)
docker compose build spark
docker compose up -d kafka spark

# 1) Backfill Parquet ADLS Gen2 -> Silver/Gold
docker exec -it lakehouse_spark spark-submit \
  --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-azure:3.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /opt/spark/work-dir/backfill_bronze_to_silver.py

# 2) Streaming ETL Unified Job (mặc định startingOffsets=latest)
docker exec -it lakehouse_spark spark-submit \
  --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-azure:3.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /opt/spark/work-dir/pipeline_streaming_etl.py

# Test đọc lại từ earliest (khi demo batch hiện có trên Kafka)
docker exec -it -e KAFKA_STARTING_OFFSETS=earliest lakehouse_spark spark-submit ... \
  /opt/spark/work-dir/pipeline_streaming_etl.py --starting-offsets earliest

# Test local không cần Azure (đọc bronze/backfill trong thư mục local)
docker exec -it lakehouse_spark spark-submit ... \
  /opt/spark/work-dir/backfill_bronze_to_silver.py --local-path /tmp/lakehouse_local_test --skip-gold
```

## Biến môi trường tuỳ chọn (mặc định an toàn cho máy 3–4 GB RAM)

- `KAFKA_STARTING_OFFSETS=latest` (có thể đặt `earliest`)
- `SPARK_MASTER=local[1]` (mặc định 1 core để tránh OOM do underthesea ~460 MB/worker trên laptop 4 GB RAM)
- `KAFKA_MAX_OFFSETS_PER_TRIGGER=500` (giới hạn message mỗi micro-batch)
- `STREAM_TRIGGER_INTERVAL=10 seconds`
- `GOLD_EVERY_BATCH=false`, `GOLD_REFRESH_EVERY_BATCHES=5`
- `QDRANT_COLLECTION=vn-news-lakehouse` (kiểm tra qua `.env`)

Qdrant payload chỉ gồm: `global_article_id`, `title`, `sapo`, `source`, `category_name`,
`published_date`, `canonical_url`, `thumbnail_url`, `comment_total` — không lưu `raw_html`/`text`/`blocks`.

## Kiểm thử

```bash
# Host: 65 test (các test Spark tự skip nếu host chưa có pyspark)
python3 -m unittest discover -s tests -v

# Trong container Spark (chạy đầy đủ cả test CountVectorizer + IDF + Delta):
docker run --rm -e PYTHONPATH=/workspace/02_spark_lakehouse \
  -v "$PWD":/workspace -w /workspace news_crawler_testing-spark:latest \
  spark-submit --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /workspace/tests/test_layer2.py -v
```

Lưu ý: trong compose, `./02_spark_lakehouse` được mount vào `/opt/spark/work-dir`
(mặc định đã có trong `PYTHONPATH` của image) để Python worker import được `transforms`.
