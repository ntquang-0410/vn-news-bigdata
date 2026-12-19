# Lớp 2 — Storage (Azure ADLS Gen2 + Spark 4.2.1 ELT)

Kế hoạch triển khai tiếp theo:

- Bronze: nhận compact JSON bundle từ Kafka (`bronze/live_raw/`) + Parquet Packer (`bronze/backfill/`).
- Spark `foreachBatch`: ghi Bronze → ELT tách 4 bảng Silver:
  - `silver/articles`
  - `silver/article_images`
  - `silver/article_tags`
  - `silver/article_comments`
- Gold: `daily_metrics`, `top_engagement`, `tfidf_keywords`.
- Embedding `title + sapo` → Qdrant Cloud; backfill 50k bài embed bằng Colab GPU T4.
