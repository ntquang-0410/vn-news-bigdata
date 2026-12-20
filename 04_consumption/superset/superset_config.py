"""Cấu hình Superset cho Lakehouse tin tức. Mọi giá trị bí mật đọc từ biến môi trường (.env)."""
import os

# Khóa ký phiên đăng nhập. Bắt buộc phải đặt trong .env (SUPERSET_SECRET_KEY).
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "")

# Chạy trên máy cá nhân qua http://localhost:8088 nên tắt ép HTTPS
TALISMAN_ENABLED = False

# Truy vấn Synapse tính tiền theo lượng dữ liệu quét: giới hạn số dòng và thời gian mặc định
ROW_LIMIT = 5000
SQL_MAX_ROW = 100000
SUPERSET_WEBSERVER_TIMEOUT = 120

# Bộ nhớ đệm kết quả biểu đồ: mở lại dashboard không phải hỏi Synapse lại (lần đầu chậm vì Synapse
# Serverless phải khởi động và đọc _delta_log). Lưu trong volume superset_data nên còn sau khi khởi động lại.
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": "/app/superset_home/cache/data",
    "CACHE_DEFAULT_TIMEOUT": 3600,  # 1 giờ; muốn dữ liệu mới ngay thì bấm "Force refresh" trên biểu đồ
}

# Cho phép hiện ảnh (thumbnail_url) trong bảng và ô chữ của biểu đồ
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {"*": ["style", "className"], "img": ["src", "alt", "width", "height"]},
    "tagNames": ["img"],
}

# Mặc định tiếng Việt cho giao diện nếu có bản dịch, không có thì dùng tiếng Anh
BABEL_DEFAULT_LOCALE = "en"
