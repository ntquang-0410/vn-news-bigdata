"""Gói JSON tổng thể gọn nhẹ cho Layer 1 (Kafka/Parquet).

- Mọi bài có ``global_article_id = <source>_<source_article_id>`` (vd vnexpress_5147912).
- Live mode (single/rss/replay) chỉ gửi JSON compact: không binary ảnh, không 14 file lẻ.
- Backfill Packer đọc archive USB/Drive (manifest.json, article.json, comments.json,
  images.json) rồi tạo cùng một cấu trúc compact để ghi Parquet vào Bronze.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from .config import COMPACT_SCHEMA_VERSION, MAX_COMPACT_COMMENTS, SOURCE_CONFIGS
from .extractor import extract_page
from .utils import category_slug_from_url, utc_now_iso


def source_from_url(url: str) -> str:
    for cfg in SOURCE_CONFIGS.values():
        try:
            if cfg.matches_host(url):
                return cfg.source
        except Exception:  # noqa: BLE001
            continue
    return "unknown"


def global_article_id(source: str, source_article_id: str | int | None) -> str:
    src = (source or "unknown").strip().lower() or "unknown"
    aid = str(source_article_id or "").strip()
    if not aid:
        aid = hashlib.sha256(f"{src}:{utc_now_iso()}".encode()).hexdigest()[:16]
    return f"{src}_{aid}"


def source_article_id_from_url(source: str, url: str) -> str:
    cfg = SOURCE_CONFIGS.get((source or "").lower())
    path = urlparse(url or "").path
    if cfg is not None:
        match = cfg.article_pattern.search(path)
        if match:
            value = match.group(0).lstrip("-")
            return re.sub(r"\.html?$", "", value, flags=re.IGNORECASE)
    match = re.search(r"-(\d{5,})\.html?$", path, re.IGNORECASE)
    if match:
        return str(match.group(1))
    from .scraper import article_id_for

    return article_id_for(url)


def _iso_value(value: Any) -> str:
    if isinstance(value, dict):
        return str(value.get("iso") or value.get("raw") or "")
    if value is None:
        return ""
    return str(value)


def normalize_category(
    category: dict[str, Any] | None,
    *,
    source: str = "",
    name: str = "",
    url: str = "",
) -> dict[str, str]:
    raw = category if isinstance(category, dict) else {}
    cat_source = str(raw.get("source") or source or "")
    cat_name = str(raw.get("name") or name or "")
    cat_url = str(raw.get("url") or url or "")
    slug = str(raw.get("slug") or "").strip()
    if not slug:
        slug = category_slug_from_url(cat_url, cat_name) if (cat_url or cat_name) else "unknown"
    return {
        "source": cat_source,
        "name": cat_name,
        "slug": slug,
        "url": cat_url,
    }


def _category_from_section(article: dict[str, Any], source: str) -> dict[str, str]:
    section = article.get("section") or []
    if isinstance(section, list):
        for item in section:
            if not isinstance(item, dict):
                continue
            href = str(item.get("href") or "")
            text = str(item.get("text") or "")
            if not href and not text:
                continue
            if text.casefold() == "trang chủ" or href.rstrip("/") in {
                "https://vnexpress.net",
                "https://tuoitre.vn",
                "https://dantri.com.vn",
            }:
                continue
            return normalize_category({"name": text, "url": href}, source=source)
    return normalize_category(None, source=source)


def compact_images(images: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not isinstance(images, list):
        return out
    for img in images:
        if not isinstance(img, dict):
            continue
        src = img.get("src") or img.get("original_src")
        if not src:
            continue
        out.append(
            {
                "src": str(img.get("src") or src),
                "original_src": str(img.get("original_src") or ""),
                "alt": str(img.get("alt") or ""),
                "caption": str(img.get("caption") or ""),
                "credit": str(img.get("credit") or ""),
                "width": str(img.get("width") or ""),
                "height": str(img.get("height") or ""),
                "link": str(img.get("link") or ""),
            }
        )
    return out


def comments_summary(comments: Any) -> dict[str, Any]:
    if not isinstance(comments, dict):
        return {
            "site": "",
            "available": False,
            "error": None,
            "total": None,
            "totalitem": None,
            "reply_total": None,
            "reply_fetched": 0,
            "fetched": 0,
            "comment_count_hint": None,
        }
    summary = {
        "site": comments.get("site"),
        "available": comments.get("available"),
        "error": comments.get("error"),
        "total": comments.get("total"),
        "totalitem": comments.get("totalitem"),
        "reply_total": comments.get("reply_total"),
        "reply_fetched": comments.get("reply_fetched"),
        "fetched": comments.get("fetched"),
        "comment_count_hint": comments.get("comment_count_hint"),
    }
    if summary["fetched"] is None:
        normalized = comments.get("normalized") or comments.get("items") or []
        summary["fetched"] = len(normalized) if isinstance(normalized, list) else 0
    return summary


def _trim_replies(replies: Any, depth: int = 0) -> list[dict[str, Any]]:
    if not isinstance(replies, list) or depth > 2:
        return []
    out: list[dict[str, Any]] = []
    for item in replies:
        if not isinstance(item, dict):
            continue
        out.append(
            {
                "id": item.get("id") or item.get("comment_id"),
                "parent_id": item.get("parent_id"),
                "author": item.get("author") or item.get("sender_fullname") or item.get("full_name"),
                "content": item.get("content") or item.get("commentContent") or "",
                "created_at": item.get("created_at") or item.get("created_date") or "",
                "likes": item.get("likes") or item.get("userlike") or 0,
                "reply_count": item.get("reply_count") or 0,
                "replies": _trim_replies(item.get("replies") or item.get("child_comments") or [], depth + 1),
            }
        )
    return out


def compact_comments(comments: Any, *, max_items: int | None = None) -> list[dict[str, Any]]:
    if not isinstance(comments, dict):
        return []
    items = comments.get("normalized")
    if not isinstance(items, list) or not items:
        items = comments.get("items") or []
    if not isinstance(items, list):
        return []
    limit = max_items if max_items is not None else MAX_COMPACT_COMMENTS
    out: list[dict[str, Any]] = []
    for item in items[: max(0, limit)]:
        if not isinstance(item, dict):
            continue
        out.append(
            {
                "id": item.get("id") or item.get("comment_id"),
                "parent_id": item.get("parent_id"),
                "author": item.get("author")
                or item.get("sender_fullname")
                or item.get("full_name"),
                "content": item.get("content") or item.get("commentContent") or "",
                "created_at": item.get("created_at") or item.get("created_date") or "",
                "likes": item.get("likes") or item.get("userlike") or 0,
                "reply_count": item.get("reply_count") or 0,
                "replies": _trim_replies(item.get("replies") or item.get("child_comments") or []),
            }
        )
    return out


def compact_from_parts(
    *,
    url: str,
    source: str,
    source_article_id: str | int | None,
    category: dict[str, Any] | None = None,
    article: dict[str, Any] | None = None,
    source_meta: dict[str, Any] | None = None,
    comments: dict[str, Any] | None = None,
    mode: str = "single",
    crawled_at: str | None = None,
    canonical_url: str | None = None,
) -> dict[str, Any]:
    art = article if isinstance(article, dict) else {}
    src_meta = source_meta if isinstance(source_meta, dict) else {}
    src = str(source or src_meta.get("site_name") or "unknown")
    aid = source_article_id or src_meta.get("article_id") or ""
    if not aid:
        aid = source_article_id_from_url(src, url)
    cat = normalize_category(category, source=src) if category else _category_from_section(art, src)
    images = compact_images(art.get("images") or [])
    primary = art.get("primary_image_urls") or art.get("image_urls") or []
    thumbnail = ""
    if images:
        thumbnail = images[0]["src"]
    elif isinstance(primary, list) and primary:
        thumbnail = str(primary[0])
    summary = comments_summary(comments)
    if comments and comments.get("normalized") is not None:
        summary["fetched"] = len(comments.get("normalized") or [])
    payload: dict[str, Any] = {
        "schema_version": COMPACT_SCHEMA_VERSION,
        "global_article_id": global_article_id(src, aid),
        "source_article_id": str(aid),
        "source": src,
        "url": url,
        "canonical_url": str(canonical_url or src_meta.get("canonical") or url),
        "ingest_mode": mode,
        "crawled_at": crawled_at or utc_now_iso(),
        "category": {"slug": cat["slug"], "name": cat["name"]},
        "article": {
            "title": str(art.get("title") or ""),
            "sapo": str(art.get("sapo") or ""),
            "text": str(art.get("text") or ""),
            "authors": art.get("authors") or [],
            "published_at_iso": _iso_value(art.get("published_at")),
            "tags": art.get("tags") or [],
            "stats": art.get("stats") or {},
            "primary_image_urls": (
                art.get("primary_image_urls")
                or ([images[0]["src"]] if images else [])
            ),
            "images": images,
            "blocks": [
                {
                    "type": str(block.get("type") or ""),
                    "text": str(block.get("text") or ""),
                }
                for block in (art.get("blocks") or [])
                if isinstance(block, dict)
            ],
        },
        "comments_summary": summary,
        "comments_normalized": compact_comments(comments),
    }
    return payload


def build_compact_payload(
    html: str,
    url: str,
    *,
    source: str | None = None,
    category: dict[str, Any] | None = None,
    comments: dict[str, Any] | None = None,
    mode: str = "single",
    crawled_at: str | None = None,
) -> dict[str, Any]:
    data = extract_page(html, url)
    source_meta = data.get("source") or {}
    article = data.get("article") or {}
    return compact_from_parts(
        url=url,
        source=source or str(source_meta.get("site_name") or "unknown"),
        source_article_id=str(source_meta.get("article_id") or ""),
        category=category,
        article=article,
        source_meta=source_meta,
        comments=comments,
        mode=mode,
        crawled_at=crawled_at,
    )


def compact_from_legacy_record(record: dict[str, Any]) -> dict[str, Any]:
    """Chuyển record 9 trường cũ (có raw_html) sang JSON compact."""
    url = str(record.get("url") or "")
    source = str(record.get("source") or "unknown")
    html = str(record.get("raw_html") or "")
    payload = build_compact_payload(
        html,
        url,
        source=source,
        category=normalize_category(
            None, source=source, name=str(record.get("category_raw") or "")
        ),
        mode=str(record.get("ingest_mode") or "rss"),
        crawled_at=str(record.get("crawled_at") or "") or None,
    )
    # fallback nếu extract_page không lấy được title/published_at
    if not payload["article"]["title"] and record.get("title"):
        payload["article"]["title"] = str(record["title"])
    if not payload["article"]["published_at_iso"] and record.get("published_at_raw"):
        payload["article"]["published_at_iso"] = str(record["published_at_raw"])
    src_id = str(record.get("source_article_id") or "")
    if src_id:
        payload["source_article_id"] = src_id
        payload["global_article_id"] = global_article_id(source, src_id)
    return payload


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


_UNSET = object()


def compact_from_archive_dir(
    article_dir: str | Path,
    *,
    mode: str = "backfill",
    bundle: Any = _UNSET,
    comments: Any = _UNSET,
) -> dict[str, Any] | None:
    """Đọc 1 folder bài đã crawl (USB/Drive) -> payload compact, không cần mạng.

    Packer có thể truyền sẵn ``bundle``/``comments`` đã đọc 1 lần từ USB để tránh
    mở lại article.json/comments.json nhiều lần trên kho lớn.
    """
    d = Path(article_dir)
    # AGENTS.md 5.2: Packer chỉ đọc article.json, comments.json, page.html
    if bundle is _UNSET:
        bundle = _read_json(d / "article.json") or {}
    if comments is _UNSET:
        comments = _read_json(d / "comments.json") or {}
    if not isinstance(bundle, dict):
        bundle = {}
    if not isinstance(comments, dict):
        comments = {}

    url = str((bundle.get("source") or {}).get("url") or "")
    if not url:
        return None
    source_meta = bundle.get("source") if isinstance(bundle.get("source"), dict) else {}
    source = str(source_meta.get("site_name") or "")
    if not source:
        source = source_from_url(url)
    aid = str(
        source_meta.get("article_id")
        or d.name.split("_", 1)[0]
        or source_article_id_from_url(source or source_from_url(url), url)
    )
    article = bundle.get("article") if isinstance(bundle.get("article"), dict) else {}
    category = bundle.get("category")
    if not category:
        category = _category_from_section(article, source)
    if not comments and isinstance(bundle.get("comments_summary"), dict):
        comments = {"comments_summary": bundle["comments_summary"]}
    crawled_at = (bundle.get("crawl") or {}).get("crawled_at") or None
    return compact_from_parts(
        url=url,
        source=source,
        source_article_id=aid,
        category=category,
        article=article,
        source_meta=source_meta,
        comments=comments if isinstance(comments, dict) else None,
        mode=mode,
        crawled_at=str(crawled_at) if crawled_at else None,
        canonical_url=str(source_meta.get("canonical") or url),
    )
