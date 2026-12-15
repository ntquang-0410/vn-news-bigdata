"""Đường dẫn lưu trữ mặc định cho crawler (có thể override bằng env / .env).

Mặc định portable cho mọi thành viên trong repo:
  <repo>/data/output/         # output crawl (bài lẻ, category, logs)
  <repo>/.drive_staging/      # staging bố cục trước khi upload Drive (SSD)
  <repo>/state/crawled_articles.db

Có thể đặt đường dẫn riêng (ổ ngoài, NAS, ...) trong file `.env` ở root repo:
  LAKEHOUSE_DATA_DIR=/duong/dan/du_lieu
  CRAWL_OUTPUT_DIR=/duong/dan/du_lieu/output
  DRIVE_STAGING_DIR=/duong/dan/staging
  CRAWL_STATE_DB=/duong/dan/state/crawled_articles.db
"""

from __future__ import annotations

import os
from pathlib import Path

try:
    from .dotenv import load_dotenv
except ImportError:  # pragma: no cover - import kiểu script
    from dotenv import load_dotenv  # type: ignore[no-redef]

load_dotenv()

REPO_ROOT = Path(__file__).resolve().parent.parent


def _env_path(name: str, default: Path) -> Path:
    raw = os.getenv(name)
    path = Path(raw).expanduser() if raw else default
    if not path.is_absolute():
        path = REPO_ROOT / path
    return path


DEFAULT_DATA_ROOT = _env_path("LAKEHOUSE_DATA_DIR", REPO_ROOT / "data")
DEFAULT_OUTPUT_DIR = str(
    _env_path("CRAWL_OUTPUT_DIR", DEFAULT_DATA_ROOT / "output")
)
DEFAULT_STAGING_DIR = str(
    _env_path("DRIVE_STAGING_DIR", REPO_ROOT / ".drive_staging")
)
DEFAULT_CATEGORIES_FILE = str(
    _env_path("CATEGORIES_FILE", Path(DEFAULT_OUTPUT_DIR) / "categories.json")
)
DEFAULT_STATE_DB = str(
    _env_path("CRAWL_STATE_DB", REPO_ROOT / "state" / "crawled_articles.db")
)
