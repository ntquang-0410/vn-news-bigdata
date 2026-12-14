"""Ghi artifact ra đĩa."""

from __future__ import annotations

import json
import mimetypes
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from .fetcher import Fetcher, FetchError
from .utils import jsonable, sha256_bytes

_SAFE_RE = re.compile(r"[^A-Za-z0-9._-]+")


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(jsonable(data), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def safe_filename(url: str, index: int | None = None) -> str:
    parsed = urlparse(url)
    name = unquote(os.path.basename(parsed.path)) or "image"
    name = _SAFE_RE.sub("-", name).strip("-") or "image"
    stem, ext = os.path.splitext(name)
    if not ext:
        ext = mimetypes.guess_extension(parsed.path.split(".")[-1]) or ".bin"
    prefix = f"{index:03d}_" if index is not None else ""
    digest = sha256_bytes(url.encode("utf-8"))[:8]
    return f"{prefix}{stem[:80]}-{digest}{ext.lower()}"


def download_images(
    fetcher: Fetcher,
    urls: list[str],
    target_dir: Path,
    *,
    referer: str | None = None,
) -> list[dict[str, Any]]:
    """Tải ảnh về ``target_dir``; bỏ qua URL data:, lỗi mạng được ghi lại."""
    target_dir.mkdir(parents=True, exist_ok=True)
    saved: list[dict[str, Any]] = []
    for index, url in enumerate(urls):
        if not url or url.startswith("data:"):
            continue
        path = target_dir / safe_filename(url, index=index)
        record: dict[str, Any] = {
            "url": url,
            "file": str(path.relative_to(target_dir.parent)),
        }
        if path.exists():
            record.update({"status": "cached", "bytes": path.stat().st_size})
            saved.append(record)
            continue
        try:
            result = fetcher.download(url, referer=referer)
        except FetchError as exc:
            record.update({"status": "error", "error": str(exc)})
            saved.append(record)
            continue

        # CDN có thể trả WebP/AVIF dù URL kết thúc .png; đổi đuôi cho khớp.
        content_type = (result.headers.get("Content-Type") or "").split(";")[0].strip()
        guessed = mimetypes.guess_extension(content_type) if content_type else None
        if guessed and path.suffix.lower() not in {guessed.lower(), ".jpeg", ".jpg"}:
            path = path.with_suffix(guessed)
            record["file"] = str(path.relative_to(target_dir.parent))

        path.write_bytes(result.content)
        record.update(
            {
                "status": "ok",
                "bytes": len(result.content),
                "content_type": content_type,
                "sha256": result.sha256,
            }
        )
        saved.append(record)
    write_json(target_dir / "index.json", saved)
    return saved
