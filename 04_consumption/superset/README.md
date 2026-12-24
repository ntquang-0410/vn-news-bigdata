# Apache Superset 4.1.1 — Lớp 5 BI Dashboard (TV3)

Kết nối trực tiếp **Azure Synapse Serverless SQL** (`vn_news_lakehouse`) qua SQLAlchemy + `pymssql` để vẽ dashboard từ 3 bảng Gold Delta.

## 1. Chuẩn bị `.env`

Thêm/kiểm tra các biến (không commit `.env` thật):

```env
SUPERSET_SECRET_KEY=<chuoi-bi-mat-ngau-nhien-32-byte>
SUPERSET_ADMIN_USER=admin
SUPERSET_ADMIN_PASSWORD=admin
SUPERSET_ADMIN_EMAIL=admin@example.com
```

> Nếu `SUPERSET_SECRET_KEY` để trống, `init_superset.sh` sẽ sinh khóa tạm cho phiên container hiện tại để demo vẫn chạy; nên đặt cố định trong `.env` để giữ session/CSRF ổn định.

## 2. Khởi động Superset (profile `bi`)

```bash
docker compose --profile bi up -d --build superset
```

- Giao diện: http://localhost:8088
- Đăng nhập mặc định: `admin` / `admin` (hoặc `SUPERSET_ADMIN_USER` / `SUPERSET_ADMIN_PASSWORD`)
- Kiểm tra trạng thái: `docker compose --profile bi ps`
- Xem log: `docker compose --profile bi logs -f superset`
- Dừng riêng Superset: `docker compose --profile bi stop superset`

Lưu ý: `docker compose up -d` mặc định **không** khởi động Superset vì service nằm trong `profiles: ["bi"]` — chỉ chạy 3 container lõi (crawler/kafka/spark) để tiết kiệm RAM.

Metadata Superset (SQLite) lưu trong volume `superset_home`, nên dữ liệu dashboard/tài khoản không mất khi restart container.

## 3. Thêm Database kết nối Synapse Serverless SQL

Trong Superset: **Settings → Database Connections → + Database → SQLAlchemy URI**:

```text
mssql+pymssql://<sql_admin_user>:<password>@vn-new-synapse-ondemand.sql.azuresynapse.net:1433/vn_news_lakehouse
```

- Driver đã được cài sẵn trong image (`pymssql` + `sqlalchemy`).
- Nhớ tạo server-level credential `Managed Identity` cho SQL login trên Synapse (xem `03_synapse_sql/README.md`) để các Delta view đọc được ADLS Gen2.
- Bấm **Test Connection** → **Connect**.

Nếu mật khẩu chứa ký tự đặc biệt, URL-encode khi đưa vào SQLAlchemy URI (ví dụ `@` → `%40`).

## 4. Công thức 4 biểu đồ trọng tâm cho Dashboard bảo vệ

Tạo 4 **Datasets** từ 3 bảng Gold (dùng **SQL Lab → SQL query** hoặc **Data → Datasets → + Dataset** với custom SQL):

### Biểu đồ 1 — Sản lượng bài báo theo ngày & đầu báo

Dataset SQL:

```sql
SELECT
    published_date,
    source,
    SUM(article_count) AS article_count
FROM gold.daily_metrics
GROUP BY published_date, source
ORDER BY published_date ASC, source ASC;
```

Cấu hình chart:
- **Chart type:** Line Chart (hoặc Bar Chart)
- **Time Column:** `published_date`
- **Metrics:** `SUM(article_count)`
- **Series:** `source`
- **Legend:** hiển thị đầu báo `vnexpress`, `tuoitre`, `dantri`.

### Biểu đồ 2 — Tỷ trọng chuyên mục

Dataset SQL:

```sql
SELECT
    category_name,
    SUM(article_count) AS article_count
FROM gold.daily_metrics
GROUP BY category_name
ORDER BY article_count DESC;
```

Cấu hình chart:
- **Chart type:** Pie Chart (hoặc Donut Chart)
- **Dimension:** `category_name`
- **Metric:** `SUM(article_count)` (**percentage** để hiển thị tỷ trọng)
- **Row limit:** 10–15 chuyên mục lớn nhất.

### Biểu đồ 3 — Top bài viết gây tranh luận nhiều nhất kèm ảnh `thumbnail_url`

Dataset SQL:

```sql
SELECT
    engagement_rank,
    global_article_id,
    published_date,
    source,
    category_name,
    title,
    comment_total,
    reply_total,
    engagement_score,
    thumbnail_url,
    canonical_url
FROM gold.top_engagement
ORDER BY engagement_score DESC, comment_total DESC;
```

Cấu hình chart:
- **Chart type:** Table
- **Columns:** `engagement_rank`, `thumbnail_url`, `title`, `source`, `published_date`, `comment_total`, `reply_total`, `engagement_score`
- **Hiển thị ảnh:** bật `HTML_SANITIZATION` đã cấu hình sẵn allowlist `img`/`src` trong `superset_config.py`.
  - Cách 1: Trong Table chart, chọn cột `thumbnail_url` → **Customize Column → URL** (hoặc dùng cột HTML/Handlebars nếu có).
  - Cách 2 (Handlebars/Table HTML): thêm cột Handlebars với template:

    ```handlebars
    <a href="{{ canonical_url }}" target="_blank" rel="noopener">
      <img src="{{ thumbnail_url }}" width="120" style="border-radius:8px;" />
    </a>
    ```

  - Cách 3 (nếu muốn chắc chắn ảnh render trong bảng): thêm cột SQL:

    ```sql
    '<a href="' + canonical_url + '" target="_blank"><img src="' + thumbnail_url + '" width="120" /></a>' AS thumbnail_html
    ```

    rồi chọn chart **Table** với cột `thumbnail_html` (HTML render).
- Sắp xếp `engagement_score DESC`, hiển thị **Top 10** dòng.

### Biểu đồ 4 — Top từ khóa tiếng Việt nổi bật

Dataset SQL:

```sql
SELECT
    keyword,
    SUM(tfidf_score) AS total_tfidf_score,
    COUNT(*) AS article_occurrences
FROM gold.tfidf_keywords
GROUP BY keyword
ORDER BY total_tfidf_score DESC;
```

Cấu hình chart:
- **Chart type:** Bar Chart (Horizontal)
- **Dimension:** `keyword`
- **Metric:** `SUM(total_tfidf_score)`
- **Row limit:** 20
- **Sort:** descending theo `total_tfidf_score`.
- Nếu dùng **Word Cloud** trên bảng `gold.tfidf_keywords`: phải bật **Sort by metric**. Không bật thì
  Superset lấy các từ đầu bảng chữ cái (`0,05_điểm`, `0-1_arsenal`, ...) thay vì từ có điểm cao nhất.

## 5. Ghép Dashboard

1. **Dashboards → + Dashboard** → đặt tên `Vietnam News AI Lakehouse — TV3`.
2. Kéo 4 chart vào lưới 2×2:
   - Trên trái: Sản lượng bài theo ngày & đầu báo
   - Trên phải: Tỷ trọng chuyên mục
   - Dưới trái: Top bài viết tranh luận kèm ảnh
   - Dưới phải: Top từ khóa tiếng Việt
3. Bấm **Save**. Khi TV2/TV1 có bài mới, bấm **Refresh** dashboard để thấy số liệu Gold mới sau lần rebuild Gold của Spark.

## 6. Xử lý sự cố thường gặp

| Lỗi | Nguyên nhân / Cách xử lý |
|---|---|
| `Cannot find the CREDENTIAL ...` | Chưa tạo server-level credential cho SQL login trên Synapse → chạy `CREATE CREDENTIAL [https://ntquang0410.dfs.core.windows.net/lakehouse] WITH IDENTITY = 'Managed Identity';` trong `master` (xem `03_synapse_sql/README.md`) |
| `No module named pymssql` | Image chưa build lại → `docker compose --profile bi up -d --build superset` |
| Không thấy dữ liệu | Chưa chạy `03_synapse_sql/create_delta_views.sql` hoặc chưa có dữ liệu mới trong Gold |
| Ảnh không hiện | Kiểm tra `thumbnail_url` là https và `HTML_SANITIZATION_SCHEMA_EXTENSIONS` có thẻ `img`/thuộc tính `src` |
| Container Superset không lên | Xem `docker compose --profile bi logs superset`; đảm bảo `SUPERSET_SECRET_KEY` hoặc để script tự sinh khóa tạm |
