# Lớp 3 & 4 — Azure Synapse Serverless SQL Catalog / Delta Views

Thư mục này chứa Metadata Catalog (Synapse) tách riêng khỏi Storage Delta (`_delta_log/` trên ADLS Gen2 `ntquang0410/lakehouse`).

| File | Vai trò |
|---|---|
| `create_delta_views.sql` | Tạo database `vn_news_lakehouse` (collation `Latin1_General_100_BIN2_UTF8`), schema `bronze/silver/gold`, 7 view `FORMAT='DELTA'` cho 4 bảng Silver + 3 bảng Gold |
| `demo_queries.sql` | 6 truy vấn T-SQL thực chiến cho TV3 trên Synapse Studio |
| `verify_synapse.py` | Kiểm tra cổng `:1433`, kết nối `pymssql` và `SELECT COUNT(*)` trên 7 view |

## 1. Cấp quyền đọc ADLS Gen2 cho Synapse

Chọn **một** trong hai cách:

### Cách A (khuyến nghị) — Synapse Managed Identity + RBAC

1. Azure Portal → Synapse workspace `vn-new-synapse` → **Identity** → bật **System assigned** → copy Principal ID.
2. Storage Account `ntquang0410` → **Access control (IAM)** → **Add role assignment**:
   - Role: `Storage Blob Data Contributor` (hoặc `Storage Blob Data Reader` nếu chỉ đọc)
   - Assign access to: Managed identity / principal ID của Synapse workspace
   - Phạm vi: container `lakehouse`
3. Nếu Storage Account giới hạn mạng, cấp quyền mạng cho Synapse workspace truy cập.
4. Nếu dùng **SQL login** (như `sqladminuser`) để query `OPENROWSET` trực tiếp URL mà không có `DATA_SOURCE`, tạo server-level credential bằng login sysadmin trong `master`:

```sql
CREATE CREDENTIAL [https://ntquang0410.dfs.core.windows.net/lakehouse]
WITH IDENTITY = 'Managed Identity';
```

Nếu dùng Entra ID user thì không cần bước này.

### Cách B — SAS token với MASTER KEY + DATABASE SCOPED CREDENTIAL

Chạy trong Synapse Studio (serverless SQL pool), không lưu secret thật vào file SQL:

```sql
IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##')
    CREATE MASTER KEY ENCRYPTION BY PASSWORD = '<mat-khau-manh>';
GO

CREATE DATABASE SCOPED CREDENTIAL lakehouse_sas
WITH IDENTITY = 'SHARED ACCESS SIGNATURE',
     SECRET = '<sas-token-khong-dau-hoi>';
GO
```

Nếu workspace không dùng Managed Identity trực tiếp với URL `https://...`, tạo thêm `EXTERNAL DATA SOURCE` trỏ tới `https://ntquang0410.dfs.core.windows.net/lakehouse` với `CREDENTIAL = lakehouse_sas`, rồi truyền `DATA_SOURCE` vào `OPENROWSET` trong các view.

## 2. Chạy `create_delta_views.sql` trên Synapse Studio

1. Mở Synapse Studio → **Develop** → **SQL script** → dán nội dung `03_synapse_sql/create_delta_views.sql`.
2. Chọn **Connect to: Built-in** (serverless SQL pool `vn-new-synapse-ondemand`).
3. Chạy toàn bộ script (F5). Script tự tạo database `vn_news_lakehouse` nếu chưa có, tạo schema `bronze/silver/gold` và 7 view:
   - `silver.articles`, `silver.article_images`, `silver.article_tags`, `silver.article_comments`
   - `gold.daily_metrics`, `gold.top_engagement`, `gold.tfidf_keywords`
4. Không có view Bronze và không expose cột HTML thô để tránh quét thừa dữ liệu trên Synapse Serverless SQL.
5. Có thể cập nhật lại định nghĩa view bất kỳ lúc nào bằng `CREATE OR ALTER VIEW` (chạy lại script).

## 3. Chạy truy vấn demo

Mở `03_synapse_sql/demo_queries.sql`, chọn database `vn_news_lakehouse` và chạy từng block hoặc toàn bộ. Gồm 6 truy vấn:
1. 10 bài mới nhất vừa cào ở `silver.articles` (chứng minh `--mode single`).
2. JOIN `silver.articles` + `article_images` + `article_tags` cho bài mới nhất.
3. Bình luận bài `vnexpress_5155533` từ `silver.article_comments`.
4. Thống kê sản lượng & tương tác từ `gold.daily_metrics`.
5. Top 10 bài tương tác cao kèm `thumbnail_url` từ `gold.top_engagement`.
6. Top 20 từ khóa tiếng Việt từ `gold.tfidf_keywords`.

## 4. Kiểm tra kết nối từ local bằng `verify_synapse.py`

Điền thông tin trong `.env` (không commit):
```env
SYNAPSE_SQL_ENDPOINT=vn-new-synapse-ondemand.sql.azuresynapse.net
SYNAPSE_SQL_DATABASE=vn_news_lakehouse
SYNAPSE_SQL_USER=...
SYNAPSE_SQL_PASSWORD=...
```

Chạy:
```bash
pip install pymssql
python 03_synapse_sql/verify_synapse.py
```

Script sẽ kiểm tra cổng TCP `1433`, đăng nhập Synapse Serverless SQL và in số dòng của 7 view. Nếu client IP chưa được phép, thêm IP vào firewall của Synapse workspace / Storage Account trong Azure Portal.

## 5. Kết nối Apache Superset (TV3)

SQLAlchemy URI chuẩn theo `AGENTS.md`:
```text
mssql+pymssql://<sql_admin_user>:<password>@vn-new-synapse-ondemand.sql.azuresynapse.net:1433/vn_news_lakehouse
```

Dataset chính: `gold.daily_metrics`, `gold.top_engagement`, `gold.tfidf_keywords` (và tùy chọn `silver.articles` với cột rút gọn).
