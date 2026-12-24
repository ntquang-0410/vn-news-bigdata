# Lớp 2 — Storage & ELT (Spark 4.2.1 + Delta Lake 4.4.1 + ADLS Gen2 + LanceDB)

Triển khai theo `AGENTS.md`:

| File | Vai trò |
|---|---|
| `Dockerfile` | Image mỏng dựa trên `apache/spark:4.2.1-python3`, cài `requirements.txt` (gồm `lancedb`, `pyarrow`, `tantivy`) |
| `requirements.txt` | `underthesea`, `qdrant-client` (legacy), `sentence-transformers`, `python-dotenv`, `lancedb`, `pyarrow`, `tantivy` |
| `spark_session.py` | `build_spark_session(app_name, local_mode=False)`: Delta 4.4.1 + ADLS Gen2 key từ env |
| `transforms.py` | Chuẩn hóa NFC/UTC+7, parse JSON compact → 4 bảng Silver, upsert Delta, rebuild 3 bảng Gold (TF-IDF bằng `underthesea` + `CountVectorizer` + `IDF`) |
| `lancedb_sync.py` | **Vector Serving mặc định:** `chunk_article_text` tiếng Việt (NFC, 900/150), nhúng `passage: [category_name] title. chunk_text`, `merge_insert("chunk_id")` lên `az://lakehouse/lancedb/vn_news_chunks`, tạo FTS index + IVF-PQ (khi >= 10.000 chunks), CLI `--stats`/`--build-indexes` |
| `qdrant_sync.py` | *(Legacy tùy chọn)* Qdrant Cloud 384 chiều + `ensure_collection_optimized` (INT8/on_disk/payload index) |
| `backfill_bronze_to_silver.py` | Đọc Parquet `bronze/backfill/` → Silver → Gold; sync vector qua `--sync-vector` / `--sync-lancedb` (hoặc `--sync-qdrant` legacy) |
| `pipeline_streaming_etl.py` | 1 job `foreachBatch`: Kafka → Bronze → 4 Silver → LanceDB chunks (hoặc Qdrant) → Gold mỗi 5 batch |
| `colab_backfill_embed.ipynb` | Colab GPU T4: đọc Delta `silver/articles` gồm `text`, chunk tiếng Việt, E5 `batch_size=256`, ghi LanceDB Azure có resume + build FTS/IVF-PQ index |

## Dữ liệu Medallion & Vector Serving

- `bronze/backfill/source=<source>/batch_*.parquet` (Packer Lớp 1)
- `bronze/live_raw/` (Delta: `global_article_id`, `raw_payload`, `ingest_mode`, `crawled_at`)
- `silver/articles/` (partition `published_date`, PK `global_article_id`, gồm cột `text`)
- `silver/article_images/`, `silver/article_tags/`, `silver/article_comments/`
- `gold/daily_metrics/`, `gold/top_engagement/` (kèm `thumbnail_url`), `gold/tfidf_keywords/`
- **LanceDB** `az://lakehouse/lancedb`, bảng **`vn_news_chunks`**:
  - Cột: `chunk_id`, `global_article_id`, `chunk_index`, `chunk_text`, `title`, `sapo`, `source`, `category_name`, `published_date`, `canonical_url`, `thumbnail_url`, `comment_total`, `vector` (384 chiều `float32`).
  - `chunk_id = f"{global_article_id}_c{idx:03d}"`; ghi idempotent `table.merge_insert("chunk_id").when_matched_update_all().when_not_matched_insert_all().execute(...)`.
  - FTS BM25 trên `chunk_text`; IVF-PQ `metric="cosine"` chỉ tạo khi `>= 10_000` chunks.

## Env

```env
VECTOR_BACKEND=lancedb
LANCEDB_URI=az://lakehouse/lancedb
LANCEDB_TABLE=vn_news_chunks
AZURE_STORAGE_ACCOUNT=ntquang0410
AZURE_STORAGE_CONTAINER=lakehouse
AZURE_STORAGE_KEY=...
```

LanceDB dùng `storage_options={"account_name": AZURE_STORAGE_ACCOUNT, "account_key": AZURE_STORAGE_KEY}` (không hardcode secret).

## Lệnh chạy trong container Spark

```bash
docker compose up -d --build kafka spark

# 1) Backfill Parquet ADLS Gen2 -> Silver/Gold + LanceDB (chunk full-text)
docker exec -it lakehouse_spark spark-submit \
  --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-azure:3.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /opt/spark/work-dir/backfill_bronze_to_silver.py --sync-vector

# 2) Streaming ETL Unified Job (mặc định VECTOR_BACKEND=lancedb)
docker exec -it lakehouse_spark spark-submit \
  --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-azure:3.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /opt/spark/work-dir/pipeline_streaming_etl.py

# 3) Kiểm tra stats / dựng FTS + IVF-PQ index cho LanceDB
docker exec -it lakehouse_spark python3 /opt/spark/work-dir/lancedb_sync.py --stats
docker exec -it lakehouse_spark python3 /opt/spark/work-dir/lancedb_sync.py --build-indexes
# Sau mỗi đợt nạp lớn: đưa chunk mới vào index, nếu không tìm kiếm RAG sẽ chậm dần
docker exec -it lakehouse_spark python3 /opt/spark/work-dir/lancedb_sync.py --optimize-indexes

# Legacy Qdrant nếu cần so sánh: thêm --sync-qdrant (hoặc VECTOR_BACKEND=qdrant)
```

Ví dụ output `--stats`:

```json
{
  "uri": "az://lakehouse/lancedb",
  "table": "vn_news_chunks",
  "exists": true,
  "total_chunks": 296,
  "unique_articles": 97,
  "fts_index": true,
  "vector_index": false
}
```

## Biến môi trường tuỳ chọn (máy 3–4 GB RAM)

- `SPARK_MASTER=local[1]`
- `KAFKA_MAX_OFFSETS_PER_TRIGGER=500`, `STREAM_TRIGGER_INTERVAL=10 seconds`
- `GOLD_EVERY_BATCH=false`, `GOLD_REFRESH_EVERY_BATCHES=5`
- `LANCEDB_TABLE=vn_news_chunks`

## Kiểm thử

```bash
# Host
python3 -m unittest discover -s tests -v

# Trong container Spark (test Spark/Delta/TF-IDF đầy đủ)
docker run --rm -e PYTHONPATH=/workspace/02_spark_lakehouse \
  -v "$PWD":/workspace -w /workspace news_crawler_testing-spark:latest \
  spark-submit --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /workspace/tests/test_layer2.py -v
```
