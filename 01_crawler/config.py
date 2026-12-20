"""Cấu hình cho container crawler thuộc Vietnam News Data Lakehouse.

Đọc toàn bộ cấu hình từ biến môi trường và khai báo nguồn dữ liệu
(RSS / Sitemap / trang category) cho VnExpress, Tuổi Trẻ, Dân trí.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

try:
    from .dotenv import load_dotenv
except ImportError:  # pragma: no cover - chạy trực tiếp main.py trong container
    try:
        from dotenv import load_dotenv  # type: ignore[no-redef]
    except ImportError:  # pragma: no cover
        load_dotenv = None  # type: ignore[assignment]

if load_dotenv is not None:
    load_dotenv()

# ---------------------------------------------------------------------------
# Thời gian Việt Nam (UTC+7, không phụ thuộc tzdata của base image)
# ---------------------------------------------------------------------------

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")


def now_vn() -> datetime:
    return datetime.now(VN_TZ)


def now_vn_iso() -> str:
    return now_vn().isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Biến môi trường
# ---------------------------------------------------------------------------


def _env(name: str, default: str) -> str:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name, str(default)))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env(name, str(default)))
    except ValueError:
        return default


KAFKA_BROKER = _env("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = _env("KAFKA_TOPIC", "vn_news_raw")
KAFKA_PARTITIONS = _env_int("KAFKA_TOPIC_PARTITIONS", 3)
KAFKA_ACKS = _env("KAFKA_ACKS", "1")
KAFKA_MAX_REQUEST_SIZE = _env_int("KAFKA_MAX_REQUEST_SIZE", 5242880)
KAFKA_WAIT_SECONDS = _env_int("KAFKA_WAIT_SECONDS", 300)

S3_ENDPOINT = _env("S3_ENDPOINT", "http://rustfs:9000")
S3_ACCESS_KEY = _env("S3_ACCESS_KEY", "lakehouse_admin")
S3_SECRET_KEY = _env("S3_SECRET_KEY", "lakehouse_secret_2026")
S3_BUCKET = _env("S3_BUCKET", "lakehouse")
S3_REGION = _env("S3_REGION", "us-east-1")

# Layer 1/2 lakehouse storage: Azure ADLS Gen2 (mặc định), local mirror hoặc S3 legacy
STORAGE_BACKEND = _env("STORAGE_BACKEND", "auto")  # auto | adls | local
ADLS_ACCOUNT_NAME = _env(
    "AZURE_STORAGE_ACCOUNT", _env("ADLS_ACCOUNT_NAME", "")
)
ADLS_ACCOUNT_KEY = _env("AZURE_STORAGE_KEY", _env("ADLS_ACCOUNT_KEY", ""))
ADLS_CONNECTION_STRING = _env("ADLS_CONNECTION_STRING", "")
ADLS_FILESYSTEM = _env(
    "AZURE_STORAGE_CONTAINER", _env("ADLS_FILESYSTEM", "lakehouse")
)
ADLS_BACKFILL_PREFIX = _env("ADLS_BACKFILL_PREFIX", "bronze/backfill")
ADLS_LIVE_RAW_PREFIX = _env("ADLS_LIVE_RAW_PREFIX", "bronze/live_raw")
ADLS_LOCAL_ROOT = _env("ADLS_LOCAL_ROOT", "/workspace/lakehouse_local")
BACKFILL_INPUT_DIR = _env("BACKFILL_INPUT_DIR", "/data/VN_News")
PACKER_BATCH_SIZE_DEFAULT = _env_int("PACKER_BATCH_SIZE", 1000)
MAX_COMPACT_COMMENTS = _env_int("MAX_COMPACT_COMMENTS", 200)
COMPACT_SCHEMA_VERSION = _env_int("COMPACT_SCHEMA_VERSION", 1)

# Layer 4/5 (dùng ở các lớp sau, đọc từ .env)
QDRANT_URL = _env("QDRANT_URL", "")
QDRANT_API_KEY = _env("QDRANT_API_KEY", "")
QDRANT_COLLECTION = _env("QDRANT_COLLECTION", "vn-news-lakehouse")
GEMINI_API_KEY = _env("GEMINI_API_KEY", "")

STATE_DB_PATH = _env("STATE_DB_PATH", "/workspace/state/seen_urls.db")
BACKFILL_CACHE_DIR = _env("BACKFILL_CACHE_DIR", "/workspace/backfill_cache")
S3_BACKFILL_PREFIX = _env("S3_BACKFILL_PREFIX", "bronze/backfill")

RSS_INTERVAL_DEFAULT = _env_int("RSS_INTERVAL", 900)
REQUEST_RATE_PER_DOMAIN = _env_float("REQUEST_RATE_PER_DOMAIN", 2.0)
REQUEST_TIMEOUT = _env_float("REQUEST_TIMEOUT", 15.0)
REQUEST_RETRIES = _env_int("REQUEST_RETRIES", 3)
FETCH_CONCURRENCY = _env_int("FETCH_CONCURRENCY", 12)
MAX_PAGES_PER_CATEGORY = _env_int("MAX_PAGES_PER_CATEGORY", 20)
BACKFILL_LIMIT_DEFAULT = _env_int("BACKFILL_LIMIT", 50000)
BACKFILL_BATCH_SIZE_DEFAULT = _env_int("BACKFILL_BATCH_SIZE", 1000)
REPLAY_COUNT_DEFAULT = _env_int("REPLAY_COUNT", 5000)
REPLAY_RATE_DEFAULT = _env_float("REPLAY_RATE", 200.0)

# ---------------------------------------------------------------------------
# Schema chuẩn dùng chung cho Kafka JSON và Parquet
# ---------------------------------------------------------------------------

SCHEMA_FIELDS: tuple[str, ...] = (
    "article_id",
    "url",
    "source",
    "title",
    "published_at_raw",
    "category_raw",
    "raw_html",
    "crawled_at",
    "ingest_mode",
)

INGEST_MODES = ("single", "rss", "backfill", "replay")

# ---------------------------------------------------------------------------
# Định nghĩa nguồn dữ liệu
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RSSFeed:
    source: str
    category: str
    url: str


@dataclass(frozen=True)
class SourceConfig:
    source: str
    display_name: str
    domains: tuple[str, ...]
    article_pattern: re.Pattern[str]
    rss_feeds: tuple[RSSFeed, ...] = ()
    sitemaps: tuple[str, ...] = ()
    sitemap_child_pattern: re.Pattern[str] | None = None
    category_pages: tuple[tuple[str, str], ...] = ()  # (category_name, url)
    pagination_style: str = "vnexpress"  # vnexpress | tuoitre | dantri
    max_pages_per_category: int = 20

    def matches_host(self, url: str) -> bool:
        from urllib.parse import urlparse

        host = urlparse(url).netloc.lower().removeprefix("www.")
        return any(host == d or host.endswith("." + d) for d in self.domains)

    def matches_article(self, url: str) -> bool:
        from urllib.parse import urlparse

        if not self.matches_host(url):
            return False
        return bool(self.article_pattern.search(urlparse(url).path))


def _feeds(source: str, items: tuple[tuple[str, str], ...]) -> tuple[RSSFeed, ...]:
    return tuple(RSSFeed(source=source, category=cat, url=url) for cat, url in items)


VNEXPRESS = SourceConfig(
    source="vnexpress",
    display_name="VnExpress",
    domains=("vnexpress.net",),
    article_pattern=re.compile(r"-\d{5,}\.html?$", re.IGNORECASE),
    rss_feeds=_feeds(
        "vnexpress",
        (
            ("Tin mới nhất", "https://vnexpress.net/rss/tin-moi-nhat.rss"),
            ("Thời sự", "https://vnexpress.net/rss/thoi-su.rss"),
            ("Thế giới", "https://vnexpress.net/rss/the-gioi.rss"),
            ("Kinh doanh", "https://vnexpress.net/rss/kinh-doanh.rss"),
            ("Khoa học công nghệ", "https://vnexpress.net/rss/khoa-hoc-cong-nghe.rss"),
            ("Thể thao", "https://vnexpress.net/rss/the-thao.rss"),
            ("Giải trí", "https://vnexpress.net/rss/giai-tri.rss"),
            ("Đời sống", "https://vnexpress.net/rss/doi-song.rss"),
            ("Giáo dục", "https://vnexpress.net/rss/giao-duc.rss"),
            ("Sức khỏe", "https://vnexpress.net/rss/suc-khoe.rss"),
            ("Pháp luật", "https://vnexpress.net/rss/phap-luat.rss"),
        ),
    ),
    sitemaps=("https://vnexpress.net/sitemap.xml",),
    sitemap_child_pattern=re.compile(r"/articles-\d{4}-sitemap\.xml", re.IGNORECASE),
    category_pages=(
        ("Thời sự", "https://vnexpress.net/thoi-su"),
        ("Thế giới", "https://vnexpress.net/the-gioi"),
        ("Kinh doanh", "https://vnexpress.net/kinh-doanh"),
        ("Pháp luật", "https://vnexpress.net/phap-luat"),
        ("Khoa học công nghệ", "https://vnexpress.net/khoa-hoc-cong-nghe"),
        ("Thể thao", "https://vnexpress.net/the-thao"),
        ("Giải trí", "https://vnexpress.net/giai-tri"),
        ("Sức khỏe", "https://vnexpress.net/suc-khoe"),
        ("Đời sống", "https://vnexpress.net/doi-song"),
        ("Giáo dục", "https://vnexpress.net/giao-duc"),
        ("Du lịch", "https://vnexpress.net/du-lich"),
        ("Xe", "https://vnexpress.net/oto-xe-may"),
        ("Bất động sản", "https://vnexpress.net/bat-dong-san"),
        ("Tâm sự", "https://vnexpress.net/tam-su"),
    ),
    pagination_style="vnexpress",
    max_pages_per_category=20,
)

TUOITRE = SourceConfig(
    source="tuoitre",
    display_name="Tuổi Trẻ",
    domains=("tuoitre.vn",),
    article_pattern=re.compile(r"-\d{15,20}\.htm$", re.IGNORECASE),
    rss_feeds=_feeds(
        "tuoitre",
        (
            ("Tin mới nhất", "https://tuoitre.vn/home.rss"),
            ("Thời sự", "https://tuoitre.vn/rss/thoi-su.rss"),
            ("Thế giới", "https://tuoitre.vn/rss/the-gioi.rss"),
            ("Kinh doanh", "https://tuoitre.vn/rss/kinh-doanh.rss"),
            ("Công nghệ", "https://tuoitre.vn/rss/cong-nghe.rss"),
            ("Thể thao", "https://tuoitre.vn/rss/the-thao.rss"),
            ("Giải trí", "https://tuoitre.vn/rss/giai-tri.rss"),
            ("Giáo dục", "https://tuoitre.vn/rss/giao-duc.rss"),
            ("Sức khỏe", "https://tuoitre.vn/rss/suc-khoe.rss"),
            ("Pháp luật", "https://tuoitre.vn/rss/phap-luat.rss"),
            ("Đời sống", "https://tuoitre.vn/rss/doi-song.rss"),
        ),
    ),
    sitemaps=("https://tuoitre.vn/sitemaps/index.rss",),
    sitemap_child_pattern=re.compile(r"StaticSitemaps/sitemaps-\d", re.IGNORECASE),
    category_pages=(
        ("Thời sự", "https://tuoitre.vn/thoi-su.htm"),
        ("Thế giới", "https://tuoitre.vn/the-gioi.htm"),
        ("Pháp luật", "https://tuoitre.vn/phap-luat.htm"),
        ("Kinh doanh", "https://tuoitre.vn/kinh-doanh.htm"),
        ("Công nghệ", "https://tuoitre.vn/cong-nghe.htm"),
        ("Xe", "https://tuoitre.vn/xe.htm"),
        ("Du lịch", "https://tuoitre.vn/du-lich.htm"),
        ("Văn hóa", "https://tuoitre.vn/van-hoa.htm"),
        ("Giải trí", "https://tuoitre.vn/giai-tri.htm"),
        ("Thể thao", "https://tuoitre.vn/the-thao.htm"),
        ("Giáo dục", "https://tuoitre.vn/giao-duc.htm"),
        ("Nhà đất", "https://tuoitre.vn/nha-dat.htm"),
        ("Sức khỏe", "https://tuoitre.vn/suc-khoe.htm"),
        ("Cộng đồng", "https://tuoitre.vn/cong-dong.htm"),
    ),
    pagination_style="tuoitre",
    max_pages_per_category=20,
)

DANTRI = SourceConfig(
    source="dantri",
    display_name="Dân trí",
    domains=("dantri.com.vn",),
    article_pattern=re.compile(r"-\d{15,20}\.htm$", re.IGNORECASE),
    rss_feeds=_feeds(
        "dantri",
        (
            ("Tin mới nhất", "https://dantri.com.vn/rss/tin-moi-nhat.rss"),
            ("Trang chủ", "https://dantri.com.vn/rss/home.rss"),
            ("Thời sự", "https://dantri.com.vn/rss/thoi-su.rss"),
            ("Thế giới", "https://dantri.com.vn/rss/the-gioi.rss"),
            ("Kinh doanh", "https://dantri.com.vn/rss/kinh-doanh.rss"),
            ("Công nghệ", "https://dantri.com.vn/rss/cong-nghe.rss"),
            ("Thể thao", "https://dantri.com.vn/rss/the-thao.rss"),
            ("Giải trí", "https://dantri.com.vn/rss/giai-tri.rss"),
            ("Giáo dục", "https://dantri.com.vn/rss/giao-duc.rss"),
            ("Sức khỏe", "https://dantri.com.vn/rss/suc-khoe.rss"),
            ("Pháp luật", "https://dantri.com.vn/rss/phap-luat.rss"),
            ("Đời sống", "https://dantri.com.vn/rss/doi-song.rss"),
        ),
    ),
    sitemaps=("https://dantri.com.vn/sitemap.xml",),
    sitemap_child_pattern=re.compile(r"/sitemaps/article-\d{4}-\d{2}-\d{2}\.xml", re.IGNORECASE),
    category_pages=(
        ("Thời sự", "https://dantri.com.vn/thoi-su.htm"),
        ("Thế giới", "https://dantri.com.vn/the-gioi.htm"),
        ("Pháp luật", "https://dantri.com.vn/phap-luat.htm"),
        ("Sức khỏe", "https://dantri.com.vn/suc-khoe.htm"),
        ("Đời sống", "https://dantri.com.vn/doi-song.htm"),
        ("Du lịch", "https://dantri.com.vn/du-lich.htm"),
        ("Kinh doanh", "https://dantri.com.vn/kinh-doanh.htm"),
        ("Bất động sản", "https://dantri.com.vn/bat-dong-san.htm"),
        ("Thể thao", "https://dantri.com.vn/the-thao.htm"),
        ("Giải trí", "https://dantri.com.vn/giai-tri.htm"),
        ("Giáo dục", "https://dantri.com.vn/giao-duc.htm"),
        ("Xe", "https://dantri.com.vn/o-to-xe-may.htm"),
        ("Nội vụ", "https://dantri.com.vn/noi-vu.htm"),
        ("Nhân ái", "https://dantri.com.vn/tam-long-nhan-ai.htm"),
        ("Công nghệ", "https://dantri.com.vn/cong-nghe.htm"),
    ),
    pagination_style="dantri",
    max_pages_per_category=30,
)

SOURCE_CONFIGS: dict[str, SourceConfig] = {
    "vnexpress": VNEXPRESS,
    "tuoitre": TUOITRE,
    "dantri": DANTRI,
}

ALL_SOURCES: tuple[str, ...] = ("vnexpress", "tuoitre", "dantri")


def get_source_config(source: str) -> SourceConfig:
    try:
        return SOURCE_CONFIGS[source.lower()]
    except KeyError as exc:
        raise ValueError(
            f"Source không hợp lệ: {source!r}. Chọn một trong {ALL_SOURCES}"
        ) from exc


def all_rss_feeds(sources: tuple[str, ...] | list[str] | None = None) -> list[RSSFeed]:
    selected = sources or ALL_SOURCES
    feeds: list[RSSFeed] = []
    for source in selected:
        feeds.extend(get_source_config(source).rss_feeds)
    return feeds
