# AGENTS.md — Vietnam News AI-Ready Data Lakehouse

> **Mục đích file này:** Cung cấp ngữ cảnh kiến trúc chuẩn, phiên bản công nghệ chốt cứng, hợp đồng dữ liệu (Data Contracts) và các quy tắc bắt buộc cho AI Coding Agents (Cursor, Claude Code, Codex, Copilot...) khi sinh mã nguồn, chỉnh sửa hoặc gỡ lỗi trong workspace này.

---

## 1. Tổng quan Dự án (Project Overview)

* **Tên hệ thống:** Vietnam News AI-Ready Data Lakehouse (Đồ án cuối kỳ môn Xử lý Dữ liệu Lớn — nhóm 3 sinh viên).
* **Mô hình kiến trúc:** **Hybrid ELT Data Lakehouse (05 Lớp chuẩn)** kết hợp **Local Docker (siêu nhẹ)** + **Azure for Students (100 USD)** + **LanceDB trên Azure ADLS Gen2** (Qdrant Cloud Free chỉ còn là backend legacy tùy chọn).
* **Mục tiêu cốt lõi:**
  1. Thu thập tin tức báo chí Việt Nam (VnExpress, Tuổi Trẻ, Dân Trí) gồm cả dữ liệu lịch sử (Backfill từ kho USB/Drive) và luồng trực tiếp (RSS / cào nóng 1 link bất kỳ / Replay demo nghẽn).
  2. Lưu trữ và xử lý theo kiến trúc Medallion (**Bronze $\rightarrow$ Silver $\rightarrow$ Gold**) chuẩn **Delta Lake** trên **Azure ADLS Gen2**.
  3. Phục vụ đồng thời 3 nhu cầu ở tầng tiêu thụ: **BI Dashboard (Apache Superset)**, **Ad-hoc SQL (Synapse Studio)** và **AI Hybrid Search / RAG Chatbot (LanceDB Full-Text Chunking + Streamlit)**.

---

## 2. Kiến trúc 05 Lớp & Luồng Dữ liệu (Architecture & Data Flow)

```text
[LỚP 1: INGESTION - Local Docker]
  (Kho USB/Drive 14 file/bài) ──► [Packer: 1.000 bài -> 1 Parquet] ───────────────────────┐
                                                                                          ▼
  (Live URL / RSS / Replay)   ──► [Crawler 4 Mode (RAM)] ──(JSON ~20KB gzip)──► [Kafka 4.4.0 KRaft]
                                                                                          │
[LỚP 2: STORAGE & ELT PROCESSING - Local Spark + Azure ADLS Gen2]                         ▼
                                                                             [Spark 4.2.1 foreachBatch]
                                                                               │        │         │
                     ┌─────────────────────────────────────────────────────────┘        │         │
                     ▼                                                                  │         │
  [Azure ADLS Gen2 (Storage)]                                                           │         │
    ├── bronze/ (backfill Parquet + live_raw Delta)                                     │         │
    ├── silver/ (ELT tách 4 bảng: articles, article_images, article_tags, comments)     │         │
    └── gold/   (3 bảng: daily_metrics, top_engagement, tfidf_keywords)                 │         │
                     │                                                                  │         │
[LỚP 3: METADATA - Tách riêng trên Azure]                                               │         │
    ├── Delta Lake 4.4.1 (_delta_log/: ACID, Schema Enforcement, Time Travel) ◄─────────┘         │
    └── Azure Synapse Serverless SQL Catalog (Database & Views FORMAT='DELTA')                    │
                     │                                                                            │
[LỚP 4: API & SERVING - 100% Cloud]                                                               │
    ├── Azure Synapse Serverless SQL Pool (:1433, Zero-Copy T-SQL API)                            │
    └── LanceDB trên ADLS Gen2 (az://lakehouse/lancedb, table vn_news_chunks) ◄──(Chunk E5 + Hybrid Vector/BM25)──┘
                     │
[LỚP 5: CONSUMPTION - BI, SQL & AI RAG]
    ├── Apache Superset (:8088, SQLAlchemy pymssql -> BI Dashboards, Top Comments & Image URL)
    ├── Azure Synapse Studio (Web T-SQL Editor -> Kiểm chứng & JOIN bảng Silver/Gold)
    └── Streamlit App (LanceDB Hybrid Search + AMD Token Lab LLM -> News RAG Chatbot)
```

---

## 3. Công nghệ & Phiên bản Chốt cứng (Pinned Stack)

**AI Agent BẮT BUỘC sử dụng đúng các phiên bản dưới đây** (không dùng tag `:latest` cho các thành phần xử lý dữ liệu để đảm bảo 3 máy chạy giống nhau):

| Lớp | Thành phần | Image / Phiên bản chốt cứng | Nơi chạy |
| :--- | :--- | :--- | :--- |
| **Lớp 1** | Crawler & Packer (4 modes) | `python:3.11-slim` (`httpx`, `beautifulsoup4`, `lxml`, `feedparser`, `kafka-python-ng`, `azure-storage-file-datalake`, `polars`, `pyarrow`) | Local Docker |
| **Lớp 1** | Message Broker | `apache/kafka:4.4.0` (KRaft mode, port `9092`) | Local Docker |
| **Lớp 1** | *(Tùy chọn)* Kafka UI | `provectuslabs/kafka-ui:v0.7.2` (Docker `profiles: ["ui"]`, port `8080`) | Local Docker |
| **Lớp 2** | Object Storage | **Azure ADLS Gen2** (`ntquang0410`, container `lakehouse`, Hierarchical Namespace ON, LRS, Hot Tier, Region `Japan East`) | Azure Cloud |
| **Lớp 2** | ELT & Streaming Engine | `apache/spark:4.2.1-python3` + `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1` + `org.apache.hadoop:hadoop-azure:3.4.1` | Local Docker |
| **Lớp 2** | NLP & Embedding | `underthesea` + Spark MLlib (`CountVectorizer` + `IDF`) + `intfloat/multilingual-e5-small` (384 chiều) + `lancedb`/`pyarrow`/`tantivy` (Full-Text Chunking) | Spark / Colab GPU |
| **Lớp 3** | Table Format & Metadata | `io.delta:delta-spark_4.2_2.13:4.4.1` (`_delta_log/`) + **Azure Synapse Serverless SQL Catalog** (`Japan East`) | Azure Cloud |
| **Lớp 4** | SQL & Vector API | **Azure Synapse Serverless SQL Pool** (`:1433`) + **LanceDB trên Azure ADLS Gen2** (`az://lakehouse/lancedb`, table `vn_news_chunks`, Hybrid Vector + BM25) + Qdrant Cloud Free (legacy tùy chọn khi `VECTOR_BACKEND=qdrant`) | Cloud PaaS / ADLS |
| **Lớp 5** | Consumption | **Apache Superset** (`apache/superset:4.1.1` + `pymssql`, `profiles: ["bi"]`, port `8088`) + **Synapse Studio (Web)** + **Streamlit** (`streamlit`, `lancedb`, `pyarrow`, `tantivy`, `sentence-transformers`, `openai`) | Local Docker / Web |

### Các công nghệ ĐÃ LOẠI BỎ (DO NOT INTRODUCE)
AI Agent **TUYỆT ĐỐI KHÔNG** tự ý thêm lại các thành phần sau vào kiến trúc hoặc `docker-compose.yml`:
* ❌ **Power BI Desktop** (đã thay bằng **Apache Superset** để chạy thuần Web/Docker, không phụ thuộc hệ điều hành Windows).
* ❌ **MinIO / RustFS** (đã chuyển sang Azure ADLS Gen2).
* ❌ **PostgreSQL (làm kho dữ liệu trung gian) / Trino / FastAPI / Hive Metastore / DBeaver** (đã thay bằng Azure Synapse Serverless SQL + Synapse Studio).
* ❌ **Azure Event Hubs / Azure Databricks / Synapse Spark Pool / Synapse Dedicated SQL Pool** (tránh lỗi `0 vCore` quota và tránh đốt tín dụng Azure Student).
* ❌ **`HashingTF`** trong Spark MLlib (bắt buộc dùng `CountVectorizer + IDF` sau khi tách từ bằng `underthesea` để tra ngược được từ tiếng Việt).

---

## 4. Cấu trúc Monorepo Workspace

Toàn bộ dự án nằm trong **1 Git Repository / 1 VS Code Workspace** và **1 Azure Resource Group (Region `Japan East`)**:

```text
vn-news-ai-lakehouse/
├── AGENTS.md                        # File này (tài liệu kiến trúc chuẩn cho AI Agent)
├── docker-compose.yml               # 3 container cốt lõi (crawler, kafka, spark) + profile ui (kafka-ui) + profile bi (superset)
├── .env.example                     # Mẫu biến môi trường (commit lên Git)
├── .env                             # Secret keys thực tế (CẤM commit lên Git)
├── .gitignore
├── README.md
│
├── 01_crawler/                      # [TV1 - Lớp 1 Ingestion] (ĐÃ HOÀN THÀNH)
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── config.py
│   ├── storage.py                   # SQLite seen_urls.db, ADLS Gen2 upload, Kafka Producer
│   ├── scraper.py                   # Async crawler & HTML/JSON extractor
│   ├── packer.py                    # Đọc kho USB (1 bài = 1 folder) -> gom 1.000 bài = 1 Parquet
│   └── main.py                      # Entrypoint 4 modes: backfill | rss | single | replay
│
├── 02_spark_lakehouse/              # [TV2 - Lớp 2 & 3 Storage, ELT Split, Metadata, Embedding]
│   ├── requirements.txt
│   ├── transforms.py                # Logic dùng chung: chuẩn hóa NFC, UTC+7, tách 4 Silver, tính 3 Gold
│   ├── lancedb_sync.py              # Chunk full-text tiếng Việt + E5 embedding + merge_insert LanceDB az://
│   ├── qdrant_sync.py               # (Legacy tùy chọn) nhúng title+sapo & upsert Qdrant Cloud
│   ├── backfill_bronze_to_silver.py # Chạy 1 lần Parquet Backfill -> Silver/Gold + sync LanceDB/Qdrant
│   ├── pipeline_streaming_etl.py    # 1 Job foreachBatch: Kafka -> Bronze -> 4 Silver -> LanceDB -> 3 Gold
│   └── colab_backfill_embed.ipynb   # Colab GPU T4 chunk 150k bài + E5 batch 256 -> LanceDB az://
│
├── 03_synapse_sql/                  # [TV2 & TV3 - Lớp 3 & 4 Metadata Catalog & SQL Views]
│   ├── create_delta_views.sql       # Tạo DB vn_news_lakehouse, schemas & Views FORMAT='DELTA'
│   └── demo_queries.sql             # 5 câu T-SQL mẫu kiểm chứng bài mới cào & JOIN ảnh/tags
│
├── 04_consumption/                  # [TV3 - Lớp 5 BI & AI RAG]
│   ├── superset/
│   │   ├── Dockerfile               # apache/superset:4.1.1 cài thêm pymssql & sqlalchemy
│   │   ├── superset_config.py       # Cấu hình kết nối & bảo mật cơ bản
│   │   └── README.md                # Hướng dẫn kết nối SQLAlchemy tới Synapse & import dashboard
│   └── streamlit_rag/
│       ├── requirements.txt
│       └── app_rag.py               # Semantic Search + News RAG Chatbot (Qdrant Cloud + Gemini)
│
└── docs_and_sample_data/            # [Chung - Báo cáo & dataset mẫu nộp cuối kỳ]
    └── sample_news_demo.parquet
```

---

## 5. Hợp đồng Dữ liệu & Schema (Data Contracts — CRITICAL)

### 5.1. Quy tắc Khóa chính Toàn cục (Bắt buộc)
* Không bao giờ dùng `article_id` gốc dạng số (ví dụ `"5147912"`) làm khóa chính đơn lẻ vì có thể trùng giữa các đầu báo.
* **Khóa chính bắt buộc trên toàn hệ thống:**
  ```python
  global_article_id = f"{source}_{article_id}"  # Ví dụ: "vnexpress_5147912"
  ```
* Dùng `global_article_id` làm **Kafka Message Key**, khóa `MERGE INTO` ở tầng Silver, khóa ngoại `FK` giữa các bảng Silver và deterministic UUID5 `point_id` trên Qdrant Cloud.

### 5.2. Xử lý Kho Dữ liệu USB/Drive Hiện có (Packer Rules)
Kho dữ liệu đã cào sẵn lưu theo cấu trúc `1 bài = 1 folder` gồm `page.html`, `article.json`, `manifest.json`, `metadata.json`, `article.txt`, `article.md`, `blocks.json`, `links.json`, `images.json`, `comments.json`, `images/`.
* **CẤM đẩy trực tiếp 14 file lẻ/bài lên ADLS Gen2** (gây thảm họa Small Files).
* **Quy tắc Packer (`--mode backfill`):**
  * Gom mỗi **$1.000$ thư mục bài báo** thành **$1$ file Parquet nén Snappy** đẩy lên `abfss://lakehouse@ntquang0410.dfs.core.windows.net/bronze/backfill/source=<source>/batch_<ts>_<idx>.parquet`.
  * Chỉ đọc 3 nguồn không trùng lặp: `article.json`, `comments.json`, và `page.html` (bỏ qua các file trùng lặp khác).
  * **KHÔNG** nhúng ảnh nhị phân (`images/*.jpg|webp`) vào Parquet hay Kafka. Giữ URL ảnh trong cột JSON; nếu cần demo ảnh vật lý (Claim-Check Pattern), chỉ upload mẫu $500 - 1.000$ ảnh thumbnail lên `media/images/<source>/<global_article_id>/`.

### 5.3. Payload JSON Siêu nhẹ trên Apache Kafka (Topic: `vn_news_raw`)
Khi chạy `--mode rss`, `--mode single --url <URL>` hoặc `--mode replay`, Crawler **tạo gói JSON tổng thể trực tiếp trên RAM** (không ghi 14 file xuống đĩa/USB), nén `gzip` ($\sim 15 - 40\text{ KB}$/tin):

```json
{
  "global_article_id": "vnexpress_5147912",
  "ingest_mode": "single",
  "crawled_at": "2026-12-19T16:20:00+07:00",
  "source": "vnexpress",
  "url": "https://vnexpress.net/...",
  "category": { "slug": "thoi-su", "name": "Thời sự" },
  "article": {
    "title": "...",
    "sapo": "...",
    "text": "...",
    "authors": ["..."],
    "published_at_iso": "2026-12-19T15:30:00+07:00",
    "tags": ["..."],
    "stats": { "words": 592, "images": 2, "paragraphs": 12 },
    "primary_image_urls": ["https://..."],
    "images": [{ "src": "...", "caption": "...", "credit": "..." }],
    "blocks": [{ "type": "paragraph", "text": "..." }]
  },
  "comments_summary": { "total": 10, "reply_total": 2 },
  "comments_normalized": []
}
```

### 5.4. Sơ đồ 3 Tầng Medallion trên Azure ADLS Gen2 (`lakehouse/`)

1. **Bronze Layer (Raw — Lớp 2 Storage):**
   * `bronze/backfill/`: File Parquet nén từ Packer (giữ nguyên `article_json`, `comments_json`, `raw_html`, `payload_json`).
   * `bronze/live_raw/`: Bảng Delta Lake lưu nguyên gói JSON tổng thể từ Kafka (`global_article_id`, `raw_payload`, `ingest_mode`, `crawled_at`).
2. **Silver Layer (ELT Split bởi Spark 4.2.1 — 4 Bảng Delta sạch, chuẩn Unicode NFC, múi giờ `UTC+7`):**
   * `silver/articles/` *(partitioned by `published_date`)*: `global_article_id` (PK), `source`, `category_slug`, `category_name`, `title`, `sapo`, `text`, `authors`, `published_at_iso`, `published_date`, `word_count`, `image_count`, `comment_total`, `reply_total`, `thumbnail_url`, `canonical_url`, `crawled_at`.
   * `silver/article_images/`: `global_article_id` (FK), `image_index`, `src`, `caption`, `credit`.
   * `silver/article_tags/`: `global_article_id` (FK), `tag`.
   * `silver/article_comments/`: `global_article_id` (FK), `comment_id`, `content`, `likes`, `created_at`.
3. **Gold Layer (BI & ML Marts — 3 Bảng Delta):**
   * `gold/daily_metrics/`: Tổng số bài, tổng từ, tổng bình luận theo `published_date`, `source`, `category_name`.
   * `gold/top_engagement/`: Xếp hạng bài viết có mức độ tương tác bình luận & phản hồi cao nhất theo chuyên mục/ngày (kèm `thumbnail_url` để hiển thị trên Apache Superset).
   * `gold/tfidf_keywords/`: Top từ khóa tiếng Việt nổi bật trích xuất bằng **`underthesea` + `CountVectorizer` + `IDF`** (tra ngược đúng từ gốc từ `vocabulary`).

### 5.5. Schema LanceDB trên Azure ADLS Gen2 (`az://lakehouse/lancedb`, bảng `vn_news_chunks`)
* **Mục tiêu:** Full-Text Chunking + Hybrid Search (Vector + BM25/RRF) cho 150.000+ bài, không bị giới hạn RAM 1 GiB của Qdrant Free.
* **Chunking tiếng Việt:** NFC, ưu tiên đoạn văn (`\n`), không cắt giữa từ, `chunk_size=900`, `chunk_overlap=150`; fallback `sapo` → `title` để mọi bài có ít nhất 1 chunk.
  * `chunk_id = f"{global_article_id}_c{idx:03d}"`
  * chuỗi nhúng: `f"passage: [{category_name}] {title}. {chunk_text}"` bằng `intfloat/multilingual-e5-small` (384 chiều, cosine, `normalize_embeddings=True`).
* **Cột bảng `vn_news_chunks`:** `chunk_id`, `global_article_id`, `chunk_index`, `chunk_text`, `title`, `sapo`, `source`, `category_name`, `published_date`, `canonical_url`, `thumbnail_url`, `comment_total`, `vector`.
* **Ghi idempotent:** `table.merge_insert("chunk_id").when_matched_update_all().when_not_matched_insert_all().execute(...)`.
* **Index:** FTS BM25 trên `chunk_text` (`create_fts_index("chunk_text", replace=True)`); IVF-PQ vector index (`metric="cosine"`) chỉ tạo khi `>= 10_000` chunks.
* **Truy vấn:** mặc định Hybrid (Vector + BM25 qua RRF); hỗ trợ Vector và Full-Text BM25; lọc metadata bằng SQL expression an toàn cho `source`, `category_name`, `published_date`.
* *(Legacy tùy chọn)* Khi `VECTOR_BACKEND=qdrant`: vẫn hỗ trợ collection `vn-news-lakehouse` 384 chiều, payload 9 trường gọn (`global_article_id`, `title`, `sapo`, `source`, `category_name`, `published_date`, `canonical_url`, `thumbnail_url`, `comment_total`), **cấm** lưu `raw_html`/`blocks`/full `text`.

### 5.6. Kết nối Apache Superset tới Azure Synapse Serverless SQL
* **Driver bắt buộc:** Cài thêm `pymssql` trong image `apache/superset:4.1.1`.
* **SQLAlchemy URI chuẩn:**
  ```text
  mssql+pymssql://<sql_admin_user>:<password>@<synapse_workspace>-ondemand.sql.azuresynapse.net:1433/vn_news_lakehouse
  ```
* **Datasets chính:** `gold.daily_metrics`, `gold.top_engagement`, `gold.tfidf_keywords` (và tùy chọn `silver.articles` với cột rút gọn).

---

## 6. Quy tắc Kỹ thuật & Ràng buộc cho AI Agent (Engineering Rules)

1. **Giới hạn RAM nghiêm ngặt cho máy Laptop:**
   * 3 container cốt lõi (`crawler`, `kafka`, `spark`) tiêu thụ $\sim 2.2\text{ GB}$ RAM.
   * Kafka: bắt buộc đặt `KAFKA_HEAP_OPTS: "-Xmx512m -Xms256m"`.
   * Spark: chạy 1 job thống nhất `foreachBatch` với `--driver-memory 1536m`. Tối ưu tần suất cập nhật bảng Gold (`if batch_id % 5 == 0:` hoặc khi có bản ghi mới trong chế độ demo).
   * Đặt `kafka-ui` trong `profiles: ["ui"]` và `superset` trong `profiles: ["bi"]` để mặc định `docker compose up -d` chỉ khởi chạy 3 container lõi tiết kiệm RAM (khi TV3 cần demo BI thì bật `--profile bi` hoặc chạy trên máy TV3).
2. **Bảo mật & Chống lỗi phổ biến:**
   * Mọi câu lệnh SQL động (nếu có) **BẮT BUỘC** dùng Parameterized Query (`?` hoặc `%s`), cấm nối chuỗi `f"... {user_input} ..."`.
   * Không bao giờ hardcode Azure Storage Key, Synapse Password, Qdrant API Key hay LLM API Key trong mã nguồn; luôn đọc qua `os.getenv()` từ file `.env`.
   * Kafka Producer luôn bật `compression_type="gzip"` và `max_request_size=5242880` ($5\text{ MB}$).
3. **Chuẩn hóa dữ liệu tiếng Việt:**
   * Luôn chuẩn hóa chuỗi sang `unicodedata.normalize("NFC", text)` ở tầng Silver để tránh lỗi lệch dấu tiếng Việt khi tìm kiếm hoặc tính TF-IDF.
   * Mọi mốc thời gian đều chuẩn hóa về múi giờ `Asia/Ho_Chi_Minh` (`UTC+7`).
4. **Quy tắc Azure FinOps (100 USD Student Credit):**
   * Không dùng `SELECT *` trên các bảng có cột `raw_html` từ Synapse Serverless SQL.
   * Luôn tách riêng Metadata (`_delta_log/`, Synapse Catalog) khỏi Storage (Bronze/Silver/Gold) trong mọi tài liệu và chú thích code.

---

## 7. Biến Môi trường Chuẩn (`.env.example`)

```env
# --- Lớp 1: Apache Kafka 4.4.0 (Local Docker) ---
KAFKA_BROKER=kafka:9092
KAFKA_TOPIC=vn_news_raw

# --- Lớp 2 & 3: Azure ADLS Gen2 (Japan East) ---
AZURE_STORAGE_ACCOUNT=ntquang0410
AZURE_STORAGE_CONTAINER=lakehouse
AZURE_STORAGE_KEY=your_azure_storage_key_here

# --- Lớp 4: Azure Synapse Serverless SQL & LanceDB trên Azure ADLS Gen2 ---
SYNAPSE_SQL_ENDPOINT=your-workspace-ondemand.sql.azuresynapse.net
SYNAPSE_SQL_DATABASE=vn_news_lakehouse
SYNAPSE_SQL_USER=your_synapse_sql_admin_user
SYNAPSE_SQL_PASSWORD=your_synapse_sql_password_here
# Vector Serving mặc định: LanceDB trên ADLS Gen2 (dùng chung AZURE_STORAGE_ACCOUNT/KEY)
VECTOR_BACKEND=lancedb
LANCEDB_URI=az://lakehouse/lancedb
LANCEDB_TABLE=vn_news_chunks

# Qdrant Cloud (legacy/tùy chọn khi VECTOR_BACKEND=qdrant)
QDRANT_URL=https://your-cluster-id.cloud.qdrant.io
QDRANT_API_KEY=your_qdrant_api_key_here
QDRANT_COLLECTION=vn-news-lakehouse

# --- Lớp 5: Apache Superset & Streamlit RAG ---
SUPERSET_SECRET_KEY=change_me_to_random_secret_key
AMD_BASE_URL=https://api.tokenlab.amd.com/v1
AMD_API_KEY=your_amd_token_lab_api_key_here
AMD_DEFAULT_MODEL=Qwen4-35B-A3B
GEMINI_API_KEY=your_gemini_api_key_here
```

---

## 8. Lệnh Vận hành & Kịch bản Demo 3 Thành viên

### Các lệnh cốt lõi
```bash
# Khởi động 3 container cốt lõi (~2.2GB RAM)
docker compose up -d

# Khởi động kèm Kafka UI (:8080) và/hoặc Apache Superset (:8088)
docker compose --profile ui up -d
docker compose --profile bi up -d

# TV1 - Đóng gói tập USB Backfill (1.000 bài -> 1 Parquet đẩy ADLS Gen2)
docker exec -it lakehouse_crawler python main.py --mode backfill --input /data/VN_News --batch-size 1000

# TV1 - Demo cào nóng 1 link bất kỳ giảng viên chọn (chạy trên RAM -> Kafka JSON ~20KB)
docker exec -it lakehouse_crawler python main.py --mode single --url "https://vnexpress.net/..."

# TV1 - Demo nghẽn Kafka (bắn nhanh 5.000 bài)
docker exec -it lakehouse_crawler python main.py --mode replay --count 5000 --rate 200

# Kiểm tra Consumer Lag bằng CLI (khi không bật Kafka UI)
docker exec -it lakehouse_kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --all-groups

# TV2 - Khởi chạy Spark 4.2.1 ELT Unified Job
docker exec -it lakehouse_spark spark-submit \
  --driver-memory 1536m \
  --packages io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-azure:3.4.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  /opt/spark/work-dir/pipeline_streaming_etl.py

# TV2 - Chunk + embed backfill lên LanceDB az://lakehouse/lancedb
# (trong spark-submit backfill_bronze_to_silver.py, thêm --sync-vector hoặc --sync-lancedb)

# TV2 - Kiểm tra / dựng FTS + IVF-PQ index cho LanceDB
docker exec -it lakehouse_spark python3 /opt/spark/work-dir/lancedb_sync.py --build-indexes

# TV3 - Chạy ứng dụng Streamlit News RAG (mặc định LanceDB Hybrid Search)
streamlit run 04_consumption/streamlit_rag/app_rag.py
```

### Luồng Demo Chuẩn (Bảo vệ đồ án)
1. **TV1 (Lớp 1):** Nhờ giảng viên chọn ngẫu nhiên 1 link bài báo mới nhất $\rightarrow$ chạy `--mode single --url "<link>"` bắn gói JSON gọn lên Kafka (không phụ thuộc USB) + chạy `--mode replay` trình diễn Consumer Lag.
2. **TV2 (Lớp 2 & 3):** Mở Spark UI (`:4040`) cho thấy job `foreachBatch` tự động phân tách 1 gói Bronze thành **4 bảng Silver** (`articles`, `article_images`, `article_tags`, `article_comments`), mở Azure Storage Browser chỉ rõ `_delta_log/` và dữ liệu `az://lakehouse/lancedb/vn_news_chunks` (chunk mới + FTS index).
3. **TV3 (Lớp 4 & 5):** Mở **Synapse Studio** chạy `JOIN` kiểm chứng đúng bài báo + ảnh giảng viên vừa chọn, bấm **Refresh** trên **Apache Superset (`:8088`)** (hiển thị xu hướng, Top bình luận & ảnh qua `Image URL`), và hỏi **Streamlit News RAG Chatbot** về nội dung bài báo vừa cào.