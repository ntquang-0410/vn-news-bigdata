# Lớp 5 - Apache Superset (BI) nối Azure Synapse

Superset 4.1.1 + driver `pymssql`, chạy bằng Docker trên máy của từng người, đọc dữ liệu chung từ Azure Synapse Serverless SQL.

## Cần có trong `.env` (ở gốc repo)

| Biến | Ghi chú |
|---|---|
| `SUPERSET_SECRET_KEY` | Chuỗi ngẫu nhiên dài: `python -c "import secrets; print(secrets.token_urlsafe(48))"` |
| `SUPERSET_ADMIN_PASSWORD` | Mật khẩu đăng nhập Superset (tự đặt, tối thiểu 8 ký tự) |
| `SYNAPSE_SQL_ENDPOINT`, `SYNAPSE_SQL_USER`, `SYNAPSE_SQL_PASSWORD`, `SYNAPSE_SQL_DATABASE` | Lấy từ Quang. **IP máy bạn phải được mở cổng 1433** |

## Chạy

```bash
docker compose --profile bi up -d superset     # lần đầu 1-2 phút, đợi trạng thái healthy
docker compose ps
```

Mở http://localhost:8088, đăng nhập `admin` + `SUPERSET_ADMIN_PASSWORD`.
Kết nối **"Synapse (vn_news_lakehouse)"** được khai sẵn khi khởi động (Settings > Database Connections).
Thử nhanh: SQL > SQL Lab, chạy `SELECT DB_NAME()`.

Tắt: `docker compose --profile bi stop superset` (dữ liệu và dashboard vẫn còn).

## Dựng dashboard tự động

Sau khi Synapse đã có view `gold.daily_metrics`, `gold.top_engagement`, `gold.tfidf_keywords`:

```bash
docker compose exec -T superset python /app/tao_dashboard.py
```

Script tạo 3 dataset (1 cái ảo để hiện ảnh thumbnail), 4 biểu đồ và dashboard **"Tin tức Lakehouse (Azure)"**
(http://localhost:8088/superset/dashboard/tin-tuc-azure/). Chạy lại nhiều lần an toàn (sửa tại chỗ, không tạo trùng).

| Biểu đồ | Dataset | Loại |
|---|---|---|
| Số bài theo ngày và theo báo | `gold.daily_metrics` | Đường |
| Số bài theo chuyên mục | `gold.daily_metrics` | Tròn |
| Top bài nhiều bình luận (kèm ảnh) | `gold.top_engagement` | Bảng |
| Từ khóa nổi bật | `gold.tfidf_keywords` | Đám mây chữ |

## Lưu ý

- Synapse Serverless tính tiền theo dữ liệu quét: không `SELECT *` trên bảng có `raw_html` (Bronze). Câu truy vấn đầu tiên có thể chậm (30-40 giây), mở dashboard trước giờ demo để làm nóng.
- Trong SQL Lab chỉ chạy một câu mỗi lần (bôi đen câu cần chạy rồi Ctrl+Enter).
- Dashboard nằm trong volume `superset_data` của từng máy, không nằm trên Azure. Muốn chia sẻ: chạy `tao_dashboard.py` trên máy kia.
- Không đưa `.env` lên Git.
