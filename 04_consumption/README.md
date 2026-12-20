# Lớp 5 — Consumption (Apache Superset BI + Synapse Studio + Streamlit News RAG)

Tầng tiêu thụ dữ liệu của Vietnam News AI Lakehouse:

- **Apache Superset 4.1.1** (`04_consumption/superset/`, profile `bi`, port `8088`):
  kết nối trực tiếp Azure Synapse Serverless SQL (`mssql+pymssql://...`) tới 3 bảng Gold
  (`gold.daily_metrics`, `gold.top_engagement`, `gold.tfidf_keywords`) để vẽ dashboard BI
  có ảnh `thumbnail_url`.
  - Khởi động: `docker compose --profile bi up -d --build superset`
  - Hướng dẫn chi tiết + 4 công thức biểu đồ: `04_consumption/superset/README.md`
- **Azure Synapse Studio**: truy vấn T-SQL kiểm chứng bài báo mới cào và JOIN Silver/Gold
  (xem `03_synapse_sql/demo_queries.sql`).
- **Streamlit News RAG & Semantic Search** (`04_consumption/streamlit_rag/`):
  - Qdrant Cloud `vn-news-lakehouse` + `intfloat/multilingual-e5-small`
  - LLM qua AMD Token Lab (OpenAI-compatible): `Qwen4-35B-A3B` (mặc định),
    `DeepSeek-V4-Flash-0731`, `Qwen3.8-27B`; fallback Gemini nếu chỉ có `GEMINI_API_KEY`.
  - Chạy: `streamlit run 04_consumption/streamlit_rag/app_rag.py`
  - Chi tiết: `04_consumption/streamlit_rag/README.md`

Mặc định `docker compose up -d` chỉ chạy 3 container lõi (crawler, kafka, spark);
Kafka UI bật bằng `--profile ui`, Apache Superset bật bằng `--profile bi`.
