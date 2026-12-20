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

# Cho phép hiện ảnh (thumbnail_url) trong bảng và ô chữ của biểu đồ
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {"*": ["style", "className"], "img": ["src", "alt", "width", "height"]},
    "tagNames": ["img"],
}

# Mặc định tiếng Việt cho giao diện nếu có bản dịch, không có thì dùng tiếng Anh
BABEL_DEFAULT_LOCALE = "en"
