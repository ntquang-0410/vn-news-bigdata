"""Cấu hình Apache Superset 4.1.1 cho Vietnam News AI Lakehouse.

- Đọc SUPERSET_SECRET_KEY từ biến môi trường/.env (không hardcode secret).
- Cấu hình bảo mật cơ bản cho demo local Docker.
- Cho phép render ảnh thumbnail_url trong Table/Handlebars chart thông qua
  HTML_SANITIZATION_SCHEMA_EXTENSIONS (giữ HTML_SANITIZATION bật).
"""

from __future__ import annotations

import os
from datetime import timedelta


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


# --- Bắt buộc: secret key cho Flask session/CSRF ---
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "").strip()
if not SECRET_KEY:
    raise RuntimeError(
        "Thiếu SUPERSET_SECRET_KEY. Hãy đặt biến này trong .env hoặc môi trường container."
    )

# --- Metadata database (SQLite trong volume superset_home) ---
SUPERSET_DATA_DIR = os.environ.get("SUPERSET_DATA_DIR", "/app/superset_home")
SQLALCHEMY_DATABASE_URI = f"sqlite:///{SUPERSET_DATA_DIR.rstrip('/')}/superset.db"
SQLALCHEMY_TRACK_MODIFICATIONS = False

# --- Bảo mật cơ bản ---
WTF_CSRF_ENABLED = True
WTF_CSRF_TIME_LIMIT = 86400
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
SESSION_COOKIE_SECURE = _env_bool("SUPERSET_COOKIE_SECURE", False)
PERMANENT_SESSION_LIFETIME = timedelta(hours=8)
TALISMAN_ENABLED = _env_bool("SUPERSET_TALISMAN_ENABLED", False)
ENABLE_PROXY_FIX = True
SUPERSET_LOAD_EXAMPLES = False
# Không mở public user; mọi truy cập phải đăng nhập
PUBLIC_ACCESS_ROLE = ""

# --- Hiển thị dữ liệu / giới hạn an toàn ---
ROW_LIMIT = 50_000
SQL_MAX_ROW_LIMIT = 100_000
SQL_MAX_ROW_LIMIT_WARNING = 50_000

# --- Render ảnh URL trong bảng / Handlebars ---
# HTML_SANITIZATION vẫn bật; chỉ mở rộng allowlist các thẻ/thuộc tính cần thiết
# cho ảnh thumbnail (http/https) và link bài gốc.
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {
        "*": ["style", "className", "class", "src", "width", "height", "target"],
        "img": ["src", "alt", "title", "width", "height", "style"],
        "a": ["href", "target", "rel", "title"],
        "div": ["style", "className"],
        "span": ["style", "className"],
    },
    "tagNames": ["img", "a", "br", "span", "div", "p", "b", "strong"],
    "protocols": {
        "src": ["http", "https"],
        "href": ["http", "https"],
    },
}

# --- Bộ nhớ đệm mặc định (đủ cho demo local, không cần Redis) ---
CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
}
DATA_CACHE_CONFIG = CACHE_CONFIG
FILTER_STATE_CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
EXPLORE_FORM_DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
}

# --- Feature flags phục vụ Handlebars / dashboard demo ---
FEATURE_FLAGS = {
    "ESCAPE_MARKDOWN_HTML": False,
    "DASHBOARD_RBAC": False,
    "ENABLE_TEMPLATE_PROCESSING": True,
}
