"""Các hàm tiện ích dùng chung."""

from __future__ import annotations

import hashlib
import html as html_lib
import re
import unicodedata
from datetime import datetime, timezone
from typing import Any, Iterable
from urllib.parse import urljoin, urlparse


_WS_RE = re.compile(r"[ \t\r\f\v]+")
_NEWLINE_RE = re.compile(r"\n{3,}")


def clean_text(value: str | None, *, keep_newlines: bool = False) -> str:
    """Chuẩn hóa khoảng trắng nhưng không đổi nội dung chữ."""
    if not value:
        return ""
    text = html_lib.unescape(value)
    text = text.replace("\xa0", " ")
    if keep_newlines:
        lines = [_WS_RE.sub(" ", line).strip() for line in text.splitlines()]
        text = "\n".join(line for line in lines if line)
    else:
        text = _WS_RE.sub(" ", text).strip()
        text = text.replace("\n", " ")
    text = re.sub(r"\s+([,.;:!?])", r"\1", text)
    return _NEWLINE_RE.sub("\n\n", text).strip()


def strip_accents(value: str) -> str:
    """Bỏ dấu tiếng Việt, phục vụ tạo slug/tên file."""
    text = unicodedata.normalize("NFD", value)
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    text = text.replace("đ", "d").replace("Đ", "D")
    return text


def slugify(value: str, max_length: int = 80) -> str:
    text = strip_accents(value or "").lower()
    text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
    if not text:
        text = "untitled"
    return text[:max_length].rstrip("-")


def category_slug_from_url(
    category_url: str | None,
    category_name: str | None = "",
    max_length: int = 120,
) -> str:
    """Tạo slug category ổn định, ưu tiên path URL để tránh trùng tên con."""
    path = (urlparse(category_url or "").path or "").strip("/")
    path = re.sub(r"\.(?:html?|php|aspx)$", "", path, flags=re.IGNORECASE)
    if path:
        slug = slugify(path.replace("/", "-"), max_length=max_length)
        if slug != "untitled":
            return slug
    return slugify(category_name or "unknown", max_length=min(max_length, 80))


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse_datetime(value: str | None) -> dict[str, Any] | None:
    """Trả về thông tin thời gian thô + ISO nếu parse được.

    VnExpress thường dùng các dạng:
    - 2026-12-14T06:39:50+07:00 (meta pubdate)
    - Thứ hai, 14/12/2026, 06:39 (GMT+7) (hiển thị)
    """
    if not value:
        return None
    raw = clean_text(value)
    info: dict[str, Any] = {"raw": raw, "iso": None, "epoch": None, "timezone": None}

    iso_candidate = raw.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(iso_candidate)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        info["iso"] = dt.isoformat()
        info["epoch"] = int(dt.timestamp())
        info["timezone"] = str(dt.tzinfo)
        return info
    except ValueError:
        pass

    m = re.search(
        r"(?:Thứ\s+\w+,\s*)?(\d{1,2})/(\d{1,2})/(\d{4})(?:,\s*(\d{1,2}):(\d{2}))?",
        raw,
        flags=re.IGNORECASE,
    )
    if m:
        day, month, year = (int(m.group(i)) for i in (1, 2, 3))
        hour = int(m.group(4) or 0)
        minute = int(m.group(5) or 0)
        tz = re.search(r"\(GMT([+-]\d{1,2})\)", raw)
        offset_hours = int(tz.group(1)) if tz else 7
        from datetime import timedelta

        dt = datetime(
            year,
            month,
            day,
            hour,
            minute,
            tzinfo=timezone(timedelta(hours=offset_hours)),
        )
        info["iso"] = dt.isoformat()
        info["epoch"] = int(dt.timestamp())
        info["timezone"] = str(dt.tzinfo)
        return info

    # epoch dạng chuỗi số (meta article_updatetime)
    if re.fullmatch(r"\d{9,11}", raw):
        dt = datetime.fromtimestamp(int(raw), tz=timezone.utc)
        info["iso"] = dt.isoformat()
        info["epoch"] = int(raw)
    return info


def absolutize(base_url: str, href: str | None) -> str | None:
    if not href:
        return None
    href = href.strip()
    if not href or href.startswith(("data:", "javascript:", "mailto:", "#")):
        return href or None
    return urljoin(base_url, href)


def unique_preserve(items: Iterable[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        key = item.strip()
        if not key:
            continue
        low = key.lower()
        if low in seen:
            continue
        seen.add(low)
        result.append(key)
    return result


def host_of(url: str) -> str:
    return urlparse(url).netloc.lower()


def jsonable(value: Any) -> Any:
    """Đảm bảo dữ liệu có thể dump JSON."""
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)
