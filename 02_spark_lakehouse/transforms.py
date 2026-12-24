"""Logic ELT dùng chung cho Lớp 2 (Bronze -> Silver -> Gold).

Hợp đồng dữ liệu theo AGENTS.md:
- Chuẩn hóa mọi chuỗi sang Unicode NFC, mọi timestamp về ``Asia/Ho_Chi_Minh`` (UTC+7).
- Tách gói compact JSON (``payload_json`` của Backfill Parquet hoặc ``raw_payload``
  của Kafka/bronze.live_raw) thành 4 bảng Silver Delta:
  ``articles``, ``article_images``, ``article_tags``, ``article_comments``.
- Không mang ``raw_html`` (hay ``blocks``) sang Silver.
- Gold gồm ``daily_metrics``, ``top_engagement`` (có ``thumbnail_url``),
  ``tfidf_keywords`` dùng ``underthesea`` + Spark MLlib ``CountVectorizer`` + ``IDF``
  (tuyệt đối không dùng ``HashingTF``).
"""

from __future__ import annotations

import re
import unicodedata
import uuid
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Any, Mapping
from zoneinfo import ZoneInfo

TIMEZONE_VN = "Asia/Ho_Chi_Minh"
TZ_VN = ZoneInfo(TIMEZONE_VN)

ARTICLES_COLUMNS: tuple[str, ...] = (
    "global_article_id",
    "source",
    "category_slug",
    "category_name",
    "title",
    "sapo",
    "text",
    "authors",
    "published_at_iso",
    "published_date",
    "word_count",
    "image_count",
    "comment_total",
    "reply_total",
    "thumbnail_url",
    "canonical_url",
    "crawled_at",
)
ARTICLE_IMAGES_COLUMNS: tuple[str, ...] = (
    "global_article_id",
    "image_index",
    "src",
    "caption",
    "credit",
)
ARTICLE_TAGS_COLUMNS: tuple[str, ...] = ("global_article_id", "tag")
ARTICLE_COMMENTS_COLUMNS: tuple[str, ...] = (
    "global_article_id",
    "comment_id",
    "author",
    "content",
    "likes",
    "parent_id",
    "reply_count",
    "created_at",
)

DAILY_METRICS_COLUMNS: tuple[str, ...] = (
    "published_date",
    "source",
    "category_name",
    "article_count",
    "total_words",
    "total_comments",
    "total_replies",
)
TOP_ENGAGEMENT_COLUMNS: tuple[str, ...] = (
    "published_date",
    "source",
    "category_name",
    "global_article_id",
    "title",
    "canonical_url",
    "thumbnail_url",
    "comment_total",
    "reply_total",
    "engagement_score",
    "engagement_rank",
)
TFIDF_KEYWORDS_COLUMNS: tuple[str, ...] = (
    "global_article_id",
    "published_date",
    "source",
    "category_name",
    "keyword",
    "tfidf_score",
    "keyword_rank",
)


# ---------------------------------------------------------------------------
# Chuẩn hóa chuỗi / thời gian (pure Python - dùng được cả ngoài Spark)
# ---------------------------------------------------------------------------


def normalize_nfc(value: Any) -> str | None:
    """Chuẩn hóa chuỗi về Unicode NFC (giữ nguyên ``None``)."""
    if value is None:
        return None
    return unicodedata.normalize("NFC", str(value))


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    return normalize_nfc(value).strip()


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


# Kiểu ngày trong RSS (RFC 822), ví dụ "Tue, 22 Dec 2026 09:41:09 +0700"
_RFC822_DATE = re.compile(r"^(?:[A-Za-z]{3},\s*)?\d{1,2}\s+[A-Za-z]{3}\s+\d{4}\s+\d")
# Khoảng trắng quanh dấu múi giờ, ví dụ "2026-12-22 06:05 + 07:00"
_SPACED_OFFSET = re.compile(r"(\d{2}:\d{2}(?:\.\d+)?)\s*([+-])\s*(\d{2}:?\d{2})$")


def parse_timestamp_vn(value: Any) -> datetime | None:
    """Parse timestamp về datetime có timezone ``Asia/Ho_Chi_Minh``.

    Nhận ISO 8601, ISO có khoảng trắng quanh múi giờ (VnExpress) và RFC 822 của
    RSS (Dân Trí, VnExpress).
    """
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), tz=TZ_VN)
        except (ValueError, OverflowError, OSError):
            return None
    text = str(value).strip()
    if not text:
        return None
    if _RFC822_DATE.match(text):
        try:
            dt = parsedate_to_datetime(text)
        except (TypeError, ValueError, IndexError):
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=TZ_VN)
        return dt.astimezone(TZ_VN)
    iso = text.replace("Z", "+00:00") if text.endswith("Z") else text
    iso = _SPACED_OFFSET.sub(r"\1\2\3", iso)
    try:
        dt = datetime.fromisoformat(iso)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                dt = datetime.strptime(text, fmt)
                break
            except ValueError:
                dt = None
        if dt is None:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ_VN)
    return dt.astimezone(TZ_VN)


def normalize_timestamp_vn(value: Any) -> str | None:
    """Đổi timestamp bất kỳ sang chuỗi ISO UTC+7, ví dụ ``...+07:00``."""
    dt = parse_timestamp_vn(value)
    if dt is None:
        return None
    return dt.isoformat(timespec="seconds")


def extract_published_date(value: Any) -> str:
    """Trích ``published_date`` (YYYY-MM-DD) theo UTC+7; thiếu -> ``undated``."""
    dt = parse_timestamp_vn(value)
    if dt is None:
        return "undated"
    return dt.date().isoformat()


def _to_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _to_optional_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _dedupe_int_list(values: list[Any]) -> list[Any]:
    out: list[Any] = []
    for item in values:
        if item not in out:
            out.append(item)
    return out


# ---------------------------------------------------------------------------
# Pure Python: payload compact -> 4 bảng Silver (dùng cho unit test & đối chiếu)
# ---------------------------------------------------------------------------


def extract_silver_tables_from_payload(payload: Mapping[str, Any]) -> dict[str, list[dict[str, Any]]]:
    """Tách 1 gói JSON compact thành rows của 4 bảng Silver (không cần Spark)."""
    empty: dict[str, list[dict[str, Any]]] = {
        "articles": [],
        "article_images": [],
        "article_tags": [],
        "article_comments": [],
    }
    if not isinstance(payload, Mapping):
        return empty
    gid = _clean_str(payload.get("global_article_id"))
    if not gid:
        return empty

    source = _clean_str(payload.get("source"))
    url = _clean_str(payload.get("url"))
    canonical_url = _clean_str(payload.get("canonical_url")) or url
    category = _as_dict(payload.get("category"))
    category_slug = _clean_str(category.get("slug"))
    category_name = _clean_str(category.get("name"))

    article = _as_dict(payload.get("article"))
    title = _clean_str(article.get("title"))
    sapo = _clean_str(article.get("sapo"))
    text = _clean_str(article.get("text"))
    authors = [
        a
        for a in (_clean_str(item) for item in _as_list(article.get("authors")))
        if a
    ]
    tags = [
        t
        for t in _dedupe_int_list(
            [_clean_str(item) for item in _as_list(article.get("tags")) if _clean_str(item)]
        )
    ]

    images: list[dict[str, Any]] = []
    for idx, raw_img in enumerate(_as_list(article.get("images"))):
        if not isinstance(raw_img, Mapping):
            continue
        src = _clean_str(raw_img.get("src") or raw_img.get("original_src"))
        if not src:
            continue
        images.append(
            {
                "global_article_id": gid,
                "image_index": idx,
                "src": src,
                "caption": _clean_str(raw_img.get("caption")),
                "credit": _clean_str(raw_img.get("credit")),
            }
        )

    primary_urls = [
        u for u in (_clean_str(x) for x in _as_list(article.get("primary_image_urls"))) if u
    ]
    thumbnail_url = images[0]["src"] if images else (primary_urls[0] if primary_urls else "")

    summary = _as_dict(payload.get("comments_summary"))
    raw_comments = _as_list(payload.get("comments_normalized"))
    stats = _as_dict(article.get("stats"))

    word_count = _to_optional_int(stats.get("words"))
    if word_count is None:
        word_count = len(text.split()) if text else 0
    image_count = _to_optional_int(stats.get("images"))
    if image_count is None:
        image_count = len(images)

    comment_total = _to_optional_int(summary.get("total"))
    if comment_total is None:
        comment_total = _to_optional_int(summary.get("fetched"))
    if comment_total is None:
        comment_total = len(raw_comments)
    reply_total = _to_int(summary.get("reply_total"), 0)

    raw_published = article.get("published_at_iso")
    published_at_iso = normalize_timestamp_vn(raw_published) or _clean_str(raw_published)
    published_date = extract_published_date(published_at_iso)
    crawled_at = normalize_timestamp_vn(payload.get("crawled_at")) or _clean_str(
        payload.get("crawled_at")
    )

    articles = [
        {
            "global_article_id": gid,
            "source": source,
            "category_slug": category_slug,
            "category_name": category_name,
            "title": title,
            "sapo": sapo,
            "text": text,
            "authors": authors,
            "published_at_iso": published_at_iso,
            "published_date": published_date,
            "word_count": int(word_count),
            "image_count": int(image_count),
            "comment_total": int(comment_total),
            "reply_total": int(reply_total),
            "thumbnail_url": thumbnail_url,
            "canonical_url": canonical_url,
            "crawled_at": crawled_at,
        }
    ]
    tag_rows = [{"global_article_id": gid, "tag": tag} for tag in tags]

    comment_rows: list[dict[str, Any]] = []
    seen_comment_ids: set[str] = set()
    for raw_comment in raw_comments:
        if not isinstance(raw_comment, Mapping):
            continue
        raw_id = (
            raw_comment.get("id")
            if raw_comment.get("id") is not None
            else raw_comment.get("comment_id")
        )
        comment_id = _clean_str(raw_id)
        if not comment_id or comment_id in seen_comment_ids:
            continue
        seen_comment_ids.add(comment_id)
        raw_parent = raw_comment.get("parent_id")
        parent_id = _clean_str(raw_parent) if raw_parent not in (None, "") else None
        raw_created = raw_comment.get("created_at")
        created_at = normalize_timestamp_vn(raw_created) or (
            _clean_str(raw_created) or None
        )
        comment_rows.append(
            {
                "global_article_id": gid,
                "comment_id": comment_id,
                "author": _clean_str(raw_comment.get("author")),
                "content": _clean_str(raw_comment.get("content")),
                "likes": _to_int(raw_comment.get("likes"), 0),
                "parent_id": parent_id,
                "reply_count": _to_int(raw_comment.get("reply_count"), 0),
                "created_at": created_at,
            }
        )

    return {
        "articles": articles,
        "article_images": images,
        "article_tags": tag_rows,
        "article_comments": comment_rows,
    }


# ---------------------------------------------------------------------------
# Tokenize tiếng Việt bằng underthesea + TF-IDF helpers
# ---------------------------------------------------------------------------

STOPWORDS_VI: frozenset[str] = frozenset(
    {
        "và",
        "của",
        "có",
        "được",
        "cho",
        "các",
        "những",
        "với",
        "trong",
        "không",
        "này",
        "người",
        "một",
        "đã",
        "khi",
        "để",
        "từ",
        "theo",
        "tại",
        "về",
        "cũng",
        "như",
        "ra",
        "đến",
        "sẽ",
        "nhiều",
        "năm",
        "ngày",
        "bị",
        "vào",
        "đó",
        "lại",
        "nhưng",
        "nên",
        "còn",
        "thì",
        "mà",
        "hơn",
        "trên",
        "sau",
        "vì",
        "do",
        "nói",
        "rất",
        "đang",
        "phải",
        "chỉ",
        "cùng",
        "nếu",
        "làm",
        "anh",
        "chị",
        "ông",
        "bà",
        "tôi",
        "họ",
        "mình",
        "em",
        "gì",
        "nhất",
        "tháng",
        "giờ",
        "thể",
        "việc",
        "điều",
        "hiện",
        "qua",
        "có_thể",
        "tiếp_tục",
        "đồng_thời",
        "hiện_nay",
        "hiện_tại",
        "thời_gian",
        "trong_khi",
        "tuy_nhiên",
        "bên_cạnh",
        "cho_biết",
        "thực_hiện",
        "theo_đó",
        "không_chỉ",
        "trước_đó",
        "sau_đó",
        "người_dân",
        "đơn_vị",
        "hoạt_động",
        "thông_tin",
        "chia_sẻ",
        "cho_rằng",
        "tham_gia",
        "trường_hợp",
        "vấn_đề",
        "liên_quan",
        "nhằm",
        "ngoài_ra",
        # Đại từ, loại từ
        "cô",
        "cậu",
        "bạn",
        "ta",
        "con",
        "chiếc",
        # Đơn vị đo, tiền tệ
        "đồng",
        "nghìn",
        "triệu",
        "tỉ",
        "tỷ",
        "usd",
        "kg",
        "km",
        "m2",
        "m²",
        "km2",
        "km²",
    }
)

# "1.700_điểm", "2-0_fulham", "10-15_phút": số dính với từ đứng sau, không phải từ khóa.
# Tên riêng có số như "u23", "covid-19", "5g" vẫn được giữ.
_NUMBER_PHRASE_RE = re.compile(r"\d[^_]*_")


def tokenize_vietnamese(text: Any) -> list[str]:
    """Tách từ tiếng Việt bằng ``underthesea`` (giữ từ ghép dạng ``giáo_dục``)."""
    if not text:
        return []
    try:
        from underthesea import word_tokenize
    except ImportError as exc:  # pragma: no cover - thiếu dependency
        raise RuntimeError(
            "Thiếu underthesea. Cài: pip install -r 02_spark_lakehouse/requirements.txt"
        ) from exc
    normalized = unicodedata.normalize("NFC", str(text)).lower()
    tokens: list[str] = []
    for raw_token in word_tokenize(normalized):
        if isinstance(raw_token, (tuple, list)):
            raw_token = " ".join(str(part) for part in raw_token)
        token = str(raw_token).strip().lower().replace(" ", "_")
        token = token.strip("_.,;:!?()[]{}|\"'“”‘’")
        if not token or "_" in token and not token.strip("_"):
            continue
        if not any(ch.isalpha() for ch in token):
            continue
        if token in STOPWORDS_VI or _NUMBER_PHRASE_RE.match(token):
            continue
        if len(token) == 1 and token.isascii():
            continue
        tokens.append(token)
    return tokens


# ---------------------------------------------------------------------------
# Spark helpers (import pyspark muộn để unit test thuần Python vẫn chạy)
# ---------------------------------------------------------------------------

_BUNDLE_SCHEMA = None
_UDF_CACHE: dict[str, Any] = {}


def _bundle_schema():
    global _BUNDLE_SCHEMA
    if _BUNDLE_SCHEMA is not None:
        return _BUNDLE_SCHEMA
    from pyspark.sql import types as T

    image_schema = T.StructType(
        [
            T.StructField("src", T.StringType()),
            T.StructField("original_src", T.StringType()),
            T.StructField("alt", T.StringType()),
            T.StructField("caption", T.StringType()),
            T.StructField("credit", T.StringType()),
        ]
    )
    stats_schema = T.StructType(
        [
            T.StructField("words", T.LongType()),
            T.StructField("images", T.LongType()),
            T.StructField("paragraphs", T.LongType()),
        ]
    )
    article_schema = T.StructType(
        [
            T.StructField("title", T.StringType()),
            T.StructField("sapo", T.StringType()),
            T.StructField("text", T.StringType()),
            T.StructField("authors", T.ArrayType(T.StringType())),
            T.StructField("published_at_iso", T.StringType()),
            T.StructField("tags", T.ArrayType(T.StringType())),
            T.StructField("stats", stats_schema),
            T.StructField("primary_image_urls", T.ArrayType(T.StringType())),
            T.StructField("images", T.ArrayType(image_schema)),
        ]
    )
    category_schema = T.StructType(
        [
            T.StructField("slug", T.StringType()),
            T.StructField("name", T.StringType()),
        ]
    )
    summary_schema = T.StructType(
        [
            T.StructField("site", T.StringType()),
            T.StructField("available", T.BooleanType()),
            T.StructField("error", T.StringType()),
            T.StructField("total", T.LongType()),
            T.StructField("totalitem", T.LongType()),
            T.StructField("reply_total", T.LongType()),
            T.StructField("reply_fetched", T.LongType()),
            T.StructField("fetched", T.LongType()),
            T.StructField("comment_count_hint", T.LongType()),
        ]
    )
    comment_schema = T.StructType(
        [
            T.StructField("id", T.StringType()),
            T.StructField("comment_id", T.StringType()),
            T.StructField("parent_id", T.StringType()),
            T.StructField("author", T.StringType()),
            T.StructField("content", T.StringType()),
            T.StructField("created_at", T.StringType()),
            T.StructField("likes", T.LongType()),
            T.StructField("reply_count", T.LongType()),
        ]
    )
    _BUNDLE_SCHEMA = T.StructType(
        [
            T.StructField("schema_version", T.IntegerType()),
            T.StructField("global_article_id", T.StringType()),
            T.StructField("source_article_id", T.StringType()),
            T.StructField("source", T.StringType()),
            T.StructField("url", T.StringType()),
            T.StructField("canonical_url", T.StringType()),
            T.StructField("ingest_mode", T.StringType()),
            T.StructField("crawled_at", T.StringType()),
            T.StructField("category", category_schema),
            T.StructField("article", article_schema),
            T.StructField("comments_summary", summary_schema),
            T.StructField("comments_normalized", T.ArrayType(comment_schema)),
        ]
    )
    return _BUNDLE_SCHEMA


def _nfc_udf():
    if "nfc" not in _UDF_CACHE:
        from pyspark.sql.functions import udf
        from pyspark.sql.types import StringType

        @udf(StringType())
        def _nfc(value):
            return normalize_nfc(value)

        _UDF_CACHE["nfc"] = _nfc
    return _UDF_CACHE["nfc"]


def _nfc_array_udf():
    if "nfc_array" not in _UDF_CACHE:
        from pyspark.sql.functions import udf
        from pyspark.sql.types import ArrayType, StringType

        @udf(ArrayType(StringType()))
        def _nfc_array(values):
            if not isinstance(values, list):
                return []
            out: list[str] = []
            for item in values:
                cleaned = _clean_str(item)
                if cleaned and cleaned not in out:
                    out.append(cleaned)
            return out

        _UDF_CACHE["nfc_array"] = _nfc_array
    return _UDF_CACHE["nfc_array"]


def normalize_timestamp_vn_udf():
    if "ts_vn" not in _UDF_CACHE:
        from pyspark.sql.functions import udf
        from pyspark.sql.types import StringType

        @udf(StringType())
        def _ts(value):
            return normalize_timestamp_vn(value)

        _UDF_CACHE["ts_vn"] = _ts
    return _UDF_CACHE["ts_vn"]


def extract_published_date_udf():
    if "pub_date" not in _UDF_CACHE:
        from pyspark.sql.functions import udf
        from pyspark.sql.types import StringType

        @udf(StringType())
        def _date(value):
            return extract_published_date(value)

        _UDF_CACHE["pub_date"] = _date
    return _UDF_CACHE["pub_date"]


def parse_bundles_df(source_df, payload_col: str = "payload_json"):
    """Parse cột JSON string thành cột struct ``_bundle`` (lọc bản ghi hợp lệ)."""
    from pyspark.sql import functions as F

    if payload_col not in source_df.columns:
        raise ValueError(f"DataFrame thiếu cột payload '{payload_col}'")
    parsed = source_df.select(
        F.col(payload_col).cast("string").alias("_payload_json")
    ).withColumn("_bundle", F.from_json(F.col("_payload_json"), _bundle_schema()))
    parsed = parsed.filter(
        F.col("_bundle.global_article_id").isNotNull()
        & (F.length(F.trim(F.col("_bundle.global_article_id"))) > 0)
    )
    return parsed


def extract_silver_tables(spark, source_df, payload_col: str = "payload_json") -> dict[str, Any]:
    """Tách DataFrame chứa JSON compact thành 4 DataFrame Silver đã chuẩn hóa."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    parsed = parse_bundles_df(source_df, payload_col=payload_col)
    nfc = _nfc_udf()
    nfc_array = _nfc_array_udf()
    ts_udf = normalize_timestamp_vn_udf()
    date_udf = extract_published_date_udf()
    b = F.col("_bundle")
    gid = F.trim(nfc(F.col("_bundle.global_article_id")))

    valid_images = F.filter(
        F.coalesce(F.col("_bundle.article.images"), F.array()),
        lambda img: F.length(F.trim(F.coalesce(img.getField("src"), F.lit("")))) > 0,
    )
    first_img_src = F.when(
        F.size(valid_images) > 0, valid_images.getItem(0).getField("src")
    )
    first_primary = F.when(
        F.size(F.coalesce(F.col("_bundle.article.primary_image_urls"), F.array())) > 0,
        F.col("_bundle.article.primary_image_urls").getItem(0),
    )

    raw_published = F.col("_bundle.article.published_at_iso")
    published_norm = ts_udf(raw_published)
    published_iso = F.coalesce(
        published_norm, nfc(F.nullif(raw_published, F.lit(""))), F.lit("")
    )
    raw_crawled = F.col("_bundle.crawled_at")
    crawled_at = F.coalesce(
        ts_udf(raw_crawled), nfc(F.nullif(raw_crawled, F.lit(""))), F.lit("")
    )
    text_col = F.coalesce(
        nfc(F.col("_bundle.article.text")), F.lit("")
    )
    word_count_fallback = F.when(
        F.length(F.trim(text_col)) > 0,
        F.size(F.split(F.trim(text_col), r"\s+")),
    ).otherwise(F.lit(0))
    word_count = F.coalesce(
        F.col("_bundle.article.stats.words").cast("int"), word_count_fallback
    ).cast("int")
    image_count = F.coalesce(
        F.col("_bundle.article.stats.images").cast("int"),
        F.size(valid_images),
        F.lit(0),
    ).cast("int")
    comment_total = F.coalesce(
        F.col("_bundle.comments_summary.total").cast("int"),
        F.col("_bundle.comments_summary.fetched").cast("int"),
        F.size(F.coalesce(F.col("_bundle.comments_normalized"), F.array())),
        F.lit(0),
    ).cast("int")
    reply_total = F.coalesce(
        F.col("_bundle.comments_summary.reply_total").cast("int"), F.lit(0)
    ).cast("int")

    articles = parsed.select(
        gid.alias("global_article_id"),
        F.coalesce(nfc(F.col("_bundle.source")), F.lit("")).alias("source"),
        F.coalesce(nfc(F.col("_bundle.category.slug")), F.lit("")).alias("category_slug"),
        F.coalesce(nfc(F.col("_bundle.category.name")), F.lit("")).alias("category_name"),
        F.coalesce(nfc(F.col("_bundle.article.title")), F.lit("")).alias("title"),
        F.coalesce(nfc(F.col("_bundle.article.sapo")), F.lit("")).alias("sapo"),
        text_col.alias("text"),
        nfc_array(F.col("_bundle.article.authors")).alias("authors"),
        published_iso.alias("published_at_iso"),
        date_udf(published_norm).alias("published_date"),
        word_count.alias("word_count"),
        image_count.alias("image_count"),
        comment_total.alias("comment_total"),
        reply_total.alias("reply_total"),
        F.coalesce(
            nfc(F.nullif(first_img_src, F.lit(""))),
            nfc(F.nullif(first_primary, F.lit(""))),
            F.lit(""),
        ).alias("thumbnail_url"),
        F.coalesce(
            nfc(F.nullif(F.col("_bundle.canonical_url"), F.lit(""))),
            nfc(F.nullif(F.col("_bundle.url"), F.lit(""))),
            F.lit(""),
        ).alias("canonical_url"),
        crawled_at.alias("crawled_at"),
    )
    dedupe_articles = Window.partitionBy("global_article_id").orderBy(
        F.col("crawled_at").desc_nulls_last(),
        F.col("published_at_iso").desc_nulls_last(),
    )
    articles = (
        articles.withColumn("_rn", F.row_number().over(dedupe_articles))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    images = (
        parsed.select(
            gid.alias("global_article_id"),
            F.posexplode(
                F.coalesce(F.col("_bundle.article.images"), F.array())
            ).alias("image_index", "img"),
        )
        .select(
            "global_article_id",
            F.col("image_index").cast("int").alias("image_index"),
            nfc(F.col("img.src")).alias("src"),
            F.coalesce(nfc(F.col("img.caption")), F.lit("")).alias("caption"),
            F.coalesce(nfc(F.col("img.credit")), F.lit("")).alias("credit"),
        )
        .filter(F.length(F.trim(F.coalesce(F.col("src"), F.lit("")))) > 0)
        .dropDuplicates(["global_article_id", "image_index"])
    )

    tags = (
        parsed.select(
            gid.alias("global_article_id"),
            F.explode(
                F.coalesce(F.col("_bundle.article.tags"), F.array())
            ).alias("tag"),
        )
        .select(
            "global_article_id",
            F.trim(nfc(F.col("tag"))).alias("tag"),
        )
        .filter(F.col("tag").isNotNull() & (F.length(F.col("tag")) > 0))
        .dropDuplicates(["global_article_id", "tag"])
    )

    comments = (
        parsed.select(
            gid.alias("global_article_id"),
            F.explode(
                F.coalesce(F.col("_bundle.comments_normalized"), F.array())
            ).alias("c"),
        )
        .select(
            "global_article_id",
            F.coalesce(
                F.nullif(F.trim(F.col("c.id")), F.lit("")),
                F.nullif(F.trim(F.col("c.comment_id")), F.lit("")),
            ).alias("comment_id"),
            F.coalesce(nfc(F.col("c.author")), F.lit("")).alias("author"),
            F.coalesce(nfc(F.col("c.content")), F.lit("")).alias("content"),
            F.coalesce(F.col("c.likes").cast("long"), F.lit(0)).alias("likes"),
            F.nullif(F.trim(F.col("c.parent_id")), F.lit("")).alias("parent_id"),
            F.coalesce(F.col("c.reply_count").cast("int"), F.lit(0)).alias("reply_count"),
            F.coalesce(
                ts_udf(F.col("c.created_at")),
                nfc(F.nullif(F.col("c.created_at"), F.lit(""))),
            ).alias("created_at"),
        )
        .filter(F.col("comment_id").isNotNull() & (F.length(F.col("comment_id")) > 0))
        .dropDuplicates(["global_article_id", "comment_id"])
    )

    return {
        "articles": articles,
        "article_images": images,
        "article_tags": tags,
        "article_comments": comments,
    }


def _delta_exists(spark, path: str) -> bool:
    from delta.tables import DeltaTable

    try:
        return bool(DeltaTable.isDeltaTable(spark, path))
    except Exception:  # noqa: BLE001
        return False


# Trên ngưỡng này danh sách mã bài quá dài, lọc theo mã không còn lợi
MAX_IDS_FOR_FILE_SKIPPING = 2000


def _merge_articles(spark, df, path: str, ids: list[str] | None = None) -> None:
    """MERGE INTO Delta bằng DeltaTable API trực tiếp (an toàn với foreachBatch).

    Tin RSS không kèm bình luận nên ``comment_total``/``reply_total`` của nó bằng 0;
    khi đó giữ số đang có trong Silver thay vì ghi đè về 0.

    ``ids`` là mọi mã bài có trong ``df``. Đưa danh sách này vào điều kiện MERGE để
    Delta bỏ qua các tệp chắc chắn không chứa bài cần tìm (dựa vào min/max của tệp),
    thay vì mở toàn bộ bảng. Kết quả ghi không đổi.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    updates = {name: F.col(f"s.`{name}`") for name in df.columns}
    for name in ("comment_total", "reply_total"):
        if name in updates:
            updates[name] = F.when(
                F.coalesce(F.col(f"s.`{name}`"), F.lit(0)) > 0, F.col(f"s.`{name}`")
            ).otherwise(F.col(f"t.`{name}`"))

    condition = F.col("t.`global_article_id`") == F.col("s.`global_article_id`")
    if ids and len(ids) <= MAX_IDS_FOR_FILE_SKIPPING:
        condition = condition & F.col("t.`global_article_id`").isin(ids)

    target = DeltaTable.forPath(df.sparkSession, path).alias("t")
    (
        target.merge(df.alias("s"), condition)
        .whenMatchedUpdate(set=updates)
        .whenNotMatchedInsertAll()
        .execute()
    )


def _delete_ids_for_children(spark, path: str, ids: list[str]) -> None:
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not ids:
        return
    try:
        existing = {
            str(row[0])
            for row in spark.read.format("delta")
            .load(path)
            .select("global_article_id")
            .distinct()
            .collect()
            if row[0]
        }
    except Exception:  # noqa: BLE001
        existing = None
    if existing is not None:
        ids = [gid for gid in ids if gid in existing]
        if not ids:
            return
    table = DeltaTable.forPath(spark, path)
    for start in range(0, len(ids), 200):
        chunk = ids[start : start + 200]
        table.delete(F.col("global_article_id").isin(chunk))


def upsert_silver_tables(spark, tables: Mapping[str, Any], base_path: str) -> dict[str, str]:
    """Ghi 4 bảng Silver Delta idempotent.

    - ``articles``: Delta MERGE theo PK ``global_article_id`` (partition theo ``published_date``).
    - 3 bảng con: xóa các dòng thuộc các ``global_article_id`` trong batch hiện tại
      (DeltaTable.delete với Column API, không nối chuỗi SQL) rồi append batch mới.
      Riêng ``article_comments`` chỉ xóa của bài có bình luận trong batch.
    """
    root = str(base_path).rstrip("/")
    articles_path = f"{root}/silver/articles"
    images_path = f"{root}/silver/article_images"
    tags_path = f"{root}/silver/article_tags"
    comments_path = f"{root}/silver/article_comments"

    articles = tables["articles"].select(*ARTICLES_COLUMNS)
    ids = [
        str(row[0])
        for row in articles.select("global_article_id").distinct().collect()
        if row[0]
    ]
    if not _delta_exists(spark, articles_path):
        (
            articles.write.format("delta")
            .partitionBy("published_date")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(articles_path)
        )
    else:
        _merge_articles(spark, articles, articles_path, ids)

    child_specs = (
        ("article_images", images_path, ARTICLE_IMAGES_COLUMNS),
        ("article_tags", tags_path, ARTICLE_TAGS_COLUMNS),
        ("article_comments", comments_path, ARTICLE_COMMENTS_COLUMNS),
    )
    for key, path, columns in child_specs:
        df = tables[key].select(*columns)
        exists = _delta_exists(spark, path)
        if exists:
            stale_ids = ids
            if key == "article_comments":
                # Chỉ thay bình luận của bài có bình luận trong batch. Tin RSS không
                # kèm bình luận, nếu xóa theo mọi id sẽ mất bình luận đã có.
                stale_ids = [
                    str(row[0])
                    for row in df.select("global_article_id").distinct().collect()
                    if row[0]
                ]
            _delete_ids_for_children(spark, path, stale_ids)
            # Chỉ append khi có dữ liệu để tránh commit rỗng
            if not df.isEmpty():
                df.write.format("delta").mode("append").save(path)
        else:
            (
                df.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(path)
            )

    return {
        "articles": articles_path,
        "article_images": images_path,
        "article_tags": tags_path,
        "article_comments": comments_path,
    }


def _tfidf_schema():
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("global_article_id", T.StringType()),
            T.StructField("published_date", T.StringType()),
            T.StructField("source", T.StringType()),
            T.StructField("category_name", T.StringType()),
            T.StructField("keyword", T.StringType()),
            T.StructField("tfidf_score", T.DoubleType()),
            T.StructField("keyword_rank", T.IntegerType()),
        ]
    )


def build_tfidf_keywords_df(spark, articles_df, top_n: int = 10):
    """TF-IDF top từ khóa bằng underthesea + MLlib CountVectorizer + IDF.

    Tra ngược chỉ số vector về đúng từ gốc qua ``CountVectorizerModel.vocabulary``.
    Cache các bước trung gian để không chạy lại UDF underthesea (~460 MB/worker).
    """
    from pyspark.ml.feature import CountVectorizer, IDF
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from pyspark.storagelevel import StorageLevel

    schema = _tfidf_schema()
    if not articles_df.take(1):
        return spark.createDataFrame([], schema)

    token_udf = F.udf(tokenize_vietnamese, T.ArrayType(T.StringType()))
    docs = articles_df.select(
        F.col("global_article_id").cast("string").alias("global_article_id"),
        F.col("published_date").cast("string").alias("published_date"),
        F.col("source").cast("string").alias("source"),
        F.col("category_name").cast("string").alias("category_name"),
        F.concat_ws(
            " ",
            F.coalesce(F.col("title"), F.lit("")),
            F.coalesce(F.col("sapo"), F.lit("")),
            F.coalesce(F.col("text"), F.lit("")),
        ).alias("content"),
    )
    tokenized = (
        docs.withColumn("tokens", token_udf(F.col("content")))
        .filter(F.size(F.col("tokens")) > 0)
        .select("global_article_id", "published_date", "source", "category_name", "tokens")
        # Với 20k+ bài, token array rất lớn: persist DISK_ONLY để nhường heap cho
        # CountVectorizer/IDF và Python worker underthesea (tránh OOM container 3.69 GiB).
        .persist(StorageLevel.DISK_ONLY)
    )
    if not tokenized.take(1):
        tokenized.unpersist()
        return spark.createDataFrame([], schema)

    tf_df = None
    try:
        vectorizer = CountVectorizer(
            inputCol="tokens", outputCol="tf", minDF=1.0, minTF=1.0
        )
        cv_model = vectorizer.fit(tokenized)
        vocabulary = list(cv_model.vocabulary)
        if not vocabulary:
            return spark.createDataFrame([], schema)

        tf_df = (
            cv_model.transform(tokenized)
            .select("global_article_id", "published_date", "source", "category_name", "tf")
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        idf = IDF(inputCol="tf", outputCol="tfidf")
        idf_model = idf.fit(tf_df)
        scored = idf_model.transform(tf_df)

        def _extract_rows(row):
            vec = row["tfidf"]
            indices = getattr(vec, "indices", None)
            values = getattr(vec, "values", None)
            if indices is not None and values is not None:
                pairs = [
                    (vocabulary[int(idx)], float(val))
                    for idx, val in zip(indices, values)
                    if val > 0
                ]
            else:  # DenseVector fallback
                dense = vec.toArray()
                pairs = [
                    (vocabulary[int(idx)], float(val))
                    for idx, val in enumerate(dense)
                    if val > 0
                ]
            pairs.sort(key=lambda item: (-item[1], item[0]))
            meta = (
                row["global_article_id"],
                row["published_date"],
                row["source"],
                row["category_name"],
            )
            for rank, (term, score) in enumerate(pairs[:top_n], start=1):
                yield (*meta, term, round(float(score), 6), rank)

        rows = (
            scored.select(
                "global_article_id",
                "published_date",
                "source",
                "category_name",
                "tfidf",
            )
            .rdd.flatMap(_extract_rows)
            .toDF(schema)
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        # Chốt kết quả top-N vào cache nhỏ; tokenized/tf_df chỉ dùng 1 lần
        rows.count()
        return rows
    finally:
        if tf_df is not None:
            tf_df.unpersist()
        tokenized.unpersist()


def _write_delta_overwrite(df, path: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )


def rebuild_gold_tables(
    spark,
    base_path: str,
    *,
    top_engagement_limit: int = 50,
    top_keywords_per_article: int = 10,
) -> dict[str, int]:
    """Tính lại 3 bảng Gold Delta từ ``silver/articles``."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    root = str(base_path).rstrip("/")
    articles = spark.read.format("delta").load(f"{root}/silver/articles")
    articles = articles.cache()

    try:
        daily = (
            articles.groupBy("published_date", "source", "category_name")
            .agg(
                F.count("*").cast("long").alias("article_count"),
                F.sum(F.coalesce(F.col("word_count"), F.lit(0)))
                .cast("long")
                .alias("total_words"),
                F.sum(F.coalesce(F.col("comment_total"), F.lit(0)))
                .cast("long")
                .alias("total_comments"),
                F.sum(F.coalesce(F.col("reply_total"), F.lit(0)))
                .cast("long")
                .alias("total_replies"),
            )
            .select(*DAILY_METRICS_COLUMNS)
        )

        engagement = articles.select(
            F.col("published_date"),
            F.col("source"),
            F.col("category_name"),
            F.col("global_article_id"),
            F.col("title"),
            F.col("canonical_url"),
            F.col("thumbnail_url"),
            F.coalesce(F.col("comment_total"), F.lit(0)).cast("long").alias("comment_total"),
            F.coalesce(F.col("reply_total"), F.lit(0)).cast("long").alias("reply_total"),
            (
                F.coalesce(F.col("comment_total"), F.lit(0))
                + F.coalesce(F.col("reply_total"), F.lit(0))
            )
            .cast("long")
            .alias("engagement_score"),
        )
        rank_window = Window.partitionBy("published_date", "category_name").orderBy(
            F.col("engagement_score").desc(),
            F.col("comment_total").desc(),
            F.col("reply_total").desc(),
            F.col("global_article_id").asc(),
        )
        top_engagement = (
            engagement.withColumn(
                "engagement_rank", F.row_number().over(rank_window).cast("int")
            )
            .filter(F.col("engagement_rank") <= int(top_engagement_limit))
            .select(*TOP_ENGAGEMENT_COLUMNS)
        )

        daily_path = f"{root}/gold/daily_metrics"
        top_path = f"{root}/gold/top_engagement"
        tfidf_path = f"{root}/gold/tfidf_keywords"
        # Hai bảng này tính nhanh nên ghi trước, không phải chờ TF-IDF
        _write_delta_overwrite(daily, daily_path)
        _write_delta_overwrite(top_engagement, top_path)

        tfidf_keywords = build_tfidf_keywords_df(
            spark, articles, top_n=int(top_keywords_per_article)
        ).select(*TFIDF_KEYWORDS_COLUMNS)
        _write_delta_overwrite(tfidf_keywords, tfidf_path)
        tfidf_keywords.unpersist()

        # Đếm từ Delta đã ghi để không phải tính lại TF-IDF lần nữa
        return {
            "daily_metrics": spark.read.format("delta").load(daily_path).count(),
            "top_engagement": spark.read.format("delta").load(top_path).count(),
            "tfidf_keywords": spark.read.format("delta").load(tfidf_path).count(),
        }
    finally:
        articles.unpersist()
