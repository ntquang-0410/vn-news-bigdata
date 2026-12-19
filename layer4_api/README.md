# Lớp 4 — API & Serving

Kế hoạch triển khai tiếp theo:

- Azure Synapse Serverless SQL (`:1433`) đọc Delta bằng `OPENROWSET(FORMAT='DELTA')`.
- Qdrant Cloud Free (vector 384 chiều): payload gọn `global_article_id, title, sapo, source, url, thumbnail_url, comment_total`.
