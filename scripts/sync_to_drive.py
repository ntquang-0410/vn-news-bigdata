#!/usr/bin/env python3
"""Bố cục toàn bộ output và đồng bộ lên Google Drive.

Luồng mặc định:
  1. Gom output crawl local (bài lẻ, category, bulk manifest) + lakehouse
     (backfill_cache, state SQLite nếu có) vào thư mục staging ``drive_export/``
     theo cấu trúc phân vùng source=/date=.
  2. Tạo catalog + manifest + checksum.
  3. Upload lên Drive bằng rclone hoặc copy vào thư mục Google Drive đã mount.

Ví dụ:
  python3 scripts/sync_to_drive.py --organize-only
  python3 scripts/sync_to_drive.py --backend rclone --rclone-remote gdrive \
      --remote-path VietnamNewsLakehouse/output
  python3 scripts/sync_to_drive.py --backend folder \
      --drive-dir "/home/me/Google Drive/My Drive"
  python3 scripts/sync_to_drive.py --dry-run
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from crawler.paths import (  # noqa: E402
    DEFAULT_OUTPUT_DIR,
    DEFAULT_STAGING_DIR,
    DEFAULT_STATE_DB,
)
from crawler.local_state import LocalSeenStore  # noqa: E402

try:
    from drive_common import (
        DEFAULT_DRIVE_DIR,
        DEFAULT_RCLONE_REMOTE,
        DEFAULT_REMOTE_PATH,
        detect_drive_backend,
        rclone_path,
    )
except ImportError:  # khi import như package scripts.sync_to_drive
    from scripts.drive_common import (  # type: ignore[no-redef]
        DEFAULT_DRIVE_DIR,
        DEFAULT_RCLONE_REMOTE,
        DEFAULT_REMOTE_PATH,
        detect_drive_backend,
        rclone_path,
    )

logger = logging.getLogger("sync_to_drive")

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")
SOURCE_BY_HOST = {
    "vnexpress.net": "vnexpress",
    "tuoitre.vn": "tuoitre",
    "dantri.com.vn": "dantri",
}
SOURCES = set(SOURCE_BY_HOST.values())
_DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})")


def now_iso() -> str:
    return datetime.now(VN_TZ).isoformat(timespec="seconds")


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def _up_to_date(src: Path, dst: Path) -> bool:
    if not dst.exists():
        return False
    try:
        s_stat = src.stat()
        d_stat = dst.stat()
        # vfat/exFAT chỉ lưu mtime độ phân giải 2 giây -> so sánh kèm dung lượng
        return d_stat.st_size == s_stat.st_size and abs(d_stat.st_mtime - s_stat.st_mtime) <= 3.0
    except OSError:
        return False


def copy_tree(src: Path, dst: Path) -> tuple[int, int]:
    """Copy incremental cây thư mục; trả về (số file, tổng byte)."""
    files = 0
    total_bytes = 0
    dst.mkdir(parents=True, exist_ok=True)
    for path in src.rglob("*"):
        if not path.is_file():
            continue
        rel = path.relative_to(src)
        target = dst / rel
        if not _up_to_date(path, target):
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)
        files += 1
        total_bytes += path.stat().st_size
    return files, total_bytes


def _source_from(host_or_name: str, url: str = "") -> str:
    value = (host_or_name or "").strip().lower()
    if value in SOURCES:
        return value
    host = urlparse(url).netloc.lower().removeprefix("www.") if url else ""
    for domain, source in SOURCE_BY_HOST.items():
        if host == domain or host.endswith("." + domain):
            return source
    for source in SOURCES:
        if source in value:
            return source
    return "unknown"


def _category_from_manifest(
    manifest: dict[str, Any],
) -> tuple[str, str, str]:
    """Đọc category đã gán lúc crawl đầu tiên.

    Manifest cũ chưa có trường category -> trả về rỗng để giữ layout legacy
    ``articles/source=/date=`` (không làm thay đổi các batch cũ đang sync).
    """
    category = manifest.get("category")
    if isinstance(category, dict):
        slug = str(category.get("slug") or "").strip()
        name = str(category.get("name") or "").strip()
        url = str(category.get("url") or "").strip()
    elif isinstance(category, str):
        slug, name, url = category.strip(), "", ""
    else:
        slug, name, url = "", "", ""
    if slug:
        slug = re.sub(r"[^A-Za-z0-9._-]+", "-", slug).strip("-") or "unknown"
    return slug, name, url


def _published_date(manifest: dict[str, Any], article: dict[str, Any]) -> tuple[str, str]:
    candidates: list[Any] = [
        (manifest.get("article") or {}).get("published_at"),
        (article.get("article") or {}).get("published_at"),
        (manifest.get("article") or {}).get("visible_date"),
        (article.get("article") or {}).get("visible_date"),
    ]
    for candidate in candidates:
        if isinstance(candidate, dict):
            for key in ("iso", "raw"):
                value = candidate.get(key)
                if value:
                    match = _DATE_RE.match(str(value))
                    if match:
                        return match.group(1), str(value)
        elif isinstance(candidate, str):
            match = _DATE_RE.match(candidate)
            if match:
                return match.group(1), candidate
    return "undated", ""


def _sqlite_snapshot(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(dst.suffix + ".tmp")
    if tmp.exists():
        tmp.unlink()
    src_conn = sqlite3.connect(str(src))
    dst_conn = sqlite3.connect(str(tmp))
    try:
        src_conn.backup(dst_conn)
        dst_conn.commit()
    finally:
        dst_conn.close()
        src_conn.close()
    tmp.replace(dst)


def organize_output(
    output_dir: Path,
    staging_dir: Path,
    *,
    lakehouse_dir: Path | None = None,
    checksums: bool = False,
    backend_info: dict[str, Any] | None = None,
    max_articles: int = 0,
) -> dict[str, Any]:
    """Sắp xếp output vào staging theo cấu trúc chuẩn cho Drive.

    ``max_articles`` > 0 giới hạn số bài mỗi batch để upload/prune xong nhanh,
    tránh ứ hàng trăm GB trên ổ tạm.
    """
    output_dir = output_dir.resolve()
    staging_dir = staging_dir.resolve()
    staging_dir.mkdir(parents=True, exist_ok=True)
    catalog_dir = staging_dir / "catalog"
    catalog_dir.mkdir(parents=True, exist_ok=True)

    # Catalog là lịch sử tích luỹ: giữ lại các bài đã upload và bị xoá khỏi ổ tạm
    existing_articles: dict[str, dict[str, Any]] = {}
    old_index = read_json(catalog_dir / "articles_index.json")
    if isinstance(old_index, dict):
        for entry in old_index.get("articles") or []:
            if isinstance(entry, dict) and entry.get("article_id"):
                existing_articles[str(entry["article_id"])] = entry
    existing_categories: dict[str, dict[str, Any]] = {}
    old_categories = read_json(catalog_dir / "categories_index.json")
    if isinstance(old_categories, dict):
        for entry in old_categories.get("categories") or []:
            if isinstance(entry, dict):
                key = f"{entry.get('source')}/{entry.get('slug')}"
                existing_categories[key] = entry

    articles: list[dict[str, Any]] = []
    categories: list[dict[str, Any]] = []
    total_files = 0
    total_bytes = 0

    # Mỗi batch chỉ stage tối đa max_articles bài (cũ nhất trước).
    # Xoá snapshot staging cũ để không upload lại cả đống tồn đọng.
    staging_articles_root = staging_dir / "articles"
    if staging_articles_root.exists():
        shutil.rmtree(staging_articles_root)

    candidates: list[tuple[float, Path]] = []
    if output_dir.exists():
        for item_dir in sorted(output_dir.iterdir()):
            if not item_dir.is_dir():
                continue
            if item_dir.name in {"categories", "logs"} or item_dir.name.startswith((".", "_")):
                continue
            manifest_path = item_dir / "manifest.json"
            if not manifest_path.exists():
                continue
            try:
                candidates.append((manifest_path.stat().st_mtime, item_dir))
            except OSError:
                continue
    candidates.sort(key=lambda pair: pair[0])
    total_pending_in_output = len(candidates)
    selected = candidates[: max(1, max_articles)] if max_articles > 0 else candidates
    selected_names = {item_dir.name for _, item_dir in selected}

    # 1. Bài lẻ: output/<article_id>_<slug>/ có manifest.json + article.json
    if output_dir.exists():
        for item_dir in sorted(output_dir.iterdir()):
            if item_dir.name not in selected_names:
                continue
            if not item_dir.is_dir():
                continue
            if item_dir.name in {"categories", "logs"} or item_dir.name.startswith((".", "_")):
                continue
            manifest_path = item_dir / "manifest.json"
            if not manifest_path.exists():
                continue
            manifest = read_json(manifest_path) or {}
            article = read_json(item_dir / "article.json") or {}
            source_raw = ((article.get("source") or {}).get("site_name")) or ""
            source = _source_from(source_raw, manifest.get("url", ""))
            date_str, published_raw = _published_date(manifest, article)
            article_id = str(
                manifest.get("article_id")
                or (article.get("source") or {}).get("article_id")
                or item_dir.name.split("_", 1)[0]
            )
            category_slug, category_name, category_url = _category_from_manifest(manifest)
            if category_slug:
                dest_dir = (
                    staging_dir
                    / "articles"
                    / f"source={source}"
                    / f"category={category_slug}"
                    / f"date={date_str}"
                    / item_dir.name
                )
            else:
                dest_dir = (
                    staging_dir
                    / "articles"
                    / f"source={source}"
                    / f"date={date_str}"
                    / item_dir.name
                )
            files, size_bytes = copy_tree(item_dir, dest_dir)
            total_files += files
            total_bytes += size_bytes

            art_meta = article.get("article") or {}
            articles.append(
                {
                    "article_id": article_id,
                    "source": source,
                    "category": category_slug,
                    "category_name": category_name,
                    "category_url": category_url,
                    "date": date_str,
                    "title": manifest.get("title")
                    or art_meta.get("title")
                    or "",
                    "url": manifest.get("url")
                    or (article.get("source") or {}).get("url")
                    or "",
                    "published_at_raw": published_raw,
                    "authors": (manifest.get("article") or {}).get("authors")
                    or art_meta.get("authors")
                    or [],
                    "tags": (manifest.get("article") or {}).get("tags")
                    or art_meta.get("tags")
                    or [],
                    "stats": (manifest.get("article") or {}).get("stats")
                    or art_meta.get("stats")
                    or {},
                    "comments": manifest.get("comments") or {},
                    "files": files,
                    "bytes": size_bytes,
                    "path": str(dest_dir.relative_to(staging_dir)),
                }
            )

    # 2. Kết quả quét category: output/categories/<site>_<cat>/articles.json
    categories_root = output_dir / "categories"
    if categories_root.exists():
        for cat_dir in sorted(categories_root.iterdir()):
            if not cat_dir.is_dir():
                continue
            if not (cat_dir / "articles.json").exists():
                continue
            folder = cat_dir.name
            source = folder.split("_", 1)[0] if "_" in folder else "unknown"
            if source not in SOURCES:
                source = "unknown"
                slug = folder
            else:
                slug = folder.split("_", 1)[1] if "_" in folder else folder
            dest_dir = staging_dir / "categories" / source / slug
            files, size_bytes = copy_tree(cat_dir, dest_dir)
            total_files += files
            total_bytes += size_bytes
            cat_data = read_json(cat_dir / "articles.json") or {}
            category_info = cat_data.get("category") if isinstance(cat_data, dict) else {}
            categories.append(
                {
                    "source": source,
                    "slug": slug,
                    "name": (category_info or {}).get("name") or slug,
                    "url": (category_info or {}).get("url") or "",
                    "article_count": cat_data.get("count", 0) if isinstance(cat_data, dict) else 0,
                    "pages_fetched": cat_data.get("pages_fetched", 0)
                    if isinstance(cat_data, dict)
                    else 0,
                    "stop_reason": cat_data.get("stop_reason")
                    if isinstance(cat_data, dict)
                    else None,
                    "files": files,
                    "bytes": size_bytes,
                    "path": str(dest_dir.relative_to(staging_dir)),
                }
            )

    # 3. Catalog chung: categories.json, readiness report, ...
    for name in ("categories.json", "readiness_report.json"):
        src = output_dir / name
        if src.exists():
            shutil.copy2(src, catalog_dir / name)

    # 4. Lakehouse workspace (nếu có)
    lakehouse_meta: dict[str, Any] = {}
    if lakehouse_dir and lakehouse_dir.exists():
        lh_dest = staging_dir / "lakehouse"
        cache_src = lakehouse_dir / "backfill_cache"
        if cache_src.exists():
            files, size_bytes = copy_tree(cache_src, lh_dest / "backfill_cache")
            total_files += files
            total_bytes += size_bytes
            lakehouse_meta["backfill_cache"] = {"files": files, "bytes": size_bytes}
        state_src = lakehouse_dir / "state" / "seen_urls.db"
        if state_src.exists():
            try:
                _sqlite_snapshot(state_src, lh_dest / "state" / "seen_urls.db")
                lakehouse_meta["state_db"] = "snapshot"
            except Exception as exc:  # noqa: BLE001
                logger.warning("Không snapshot được SQLite state %s: %s", state_src, exc)

    # 5. Catalog indexes (merge với lịch sử các bài đã upload trước đó)
    merged_articles: dict[str, dict[str, Any]] = dict(existing_articles)
    for article in articles:
        merged_articles[article["article_id"]] = article
    all_articles = sorted(
        merged_articles.values(),
        key=lambda a: (a.get("source", ""), a.get("date", ""), a.get("article_id", "")),
    )

    merged_categories: dict[str, dict[str, Any]] = dict(existing_categories)
    for category in categories:
        merged_categories[f"{category['source']}/{category['slug']}"] = category
    all_categories = sorted(
        merged_categories.values(), key=lambda c: (c.get("source", ""), c.get("slug", ""))
    )

    by_source: dict[str, int] = {}
    for article in all_articles:
        by_source[article["source"]] = by_source.get(article["source"], 0) + 1

    write_json(
        catalog_dir / "articles_index.json",
        {
            "generated_at": now_iso(),
            "count": len(all_articles),
            "by_source": by_source,
            "articles": all_articles,
        },
    )
    write_json(
        catalog_dir / "categories_index.json",
        {
            "generated_at": now_iso(),
            "count": len(all_categories),
            "categories": all_categories,
        },
    )

    readme = f"""# Vietnam News Output Export

Bố cục được tạo tự động lúc {now_iso()} bởi `scripts/sync_to_drive.py`.

```
articles/source=<vnexpress|tuoitre|dantri>/category=<category_slug>/date=<YYYY-MM-DD>/<article_id>_<slug>/
    page.html, article.json, metadata.json, article.md, article.txt,
    blocks.json, links.json, images.json, comments.json, manifest.json, images/
articles/source=<source>/date=<YYYY-MM-DD>/<article_id>_<slug>/   (bài cũ chưa gán category)
categories/<source>/<category_slug>/
    articles.json (danh sách URL bài viết), bulk_manifest.json (nếu có)
catalog/
    articles_index.json, categories_index.json, categories.json,
    export_manifest.json, checksums.sha256 (nếu bật --checksums), readiness_report.json
lakehouse/
    backfill_cache/source=<source>/batch_*.parquet
    state/seen_urls.db (snapshot SQLite nếu có)
```

- Bài chờ upload kỳ này: {len(articles)} bài (tổng catalog: {len(all_articles)} bài)
- Category: {len(all_categories)} thư mục
- Tổng file (kỳ này): {total_files}
- Tổng dung lượng (kỳ này): {total_bytes / 1024 / 1024:.2f} MB

Ghi chú: sau khi upload thành công, bài trong `articles/` có thể bị xoá khỏi ổ tạm
để tiết kiệm chỗ; lịch sử toàn bộ bài đã upload vẫn nằm trong
`catalog/articles_index.json`.
"""
    (staging_dir / "README.md").write_text(readme, encoding="utf-8")

    # 6. Checksums (tuỳ chọn)
    checksum_file = catalog_dir / "checksums.sha256"
    if checksums:
        lines: list[str] = []
        for path in sorted(staging_dir.rglob("*")):
            if not path.is_file() or path == checksum_file:
                continue
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            lines.append(f"{digest}  {path.relative_to(staging_dir).as_posix()}")
        checksum_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    manifest = {
        "exported_at": now_iso(),
        "output_dir": str(output_dir),
        "staging_dir": str(staging_dir),
        "article_count": len(all_articles),
        "pending_article_count": len(articles),
        "pending_in_output_total": total_pending_in_output,
        "max_articles_per_sync": max_articles,
        "category_count": len(all_categories),
        "by_source": by_source,
        "lakehouse": lakehouse_meta,
        "backend": backend_info,
        "total_files": total_files,
        "total_bytes": total_bytes,
        "checksums": bool(checksums),
    }
    write_json(catalog_dir / "export_manifest.json", manifest)
    logger.info(
        "Đã bố cục: %d bài chờ upload (còn %d bài trong output; catalog tổng %d), "
        "%d category, %d file, %.2f MB -> %s",
        len(articles),
        total_pending_in_output,
        len(all_articles),
        len(all_categories),
        total_files,
        total_bytes / 1024 / 1024,
        staging_dir,
    )
    return manifest


def upload_with_rclone(
    staging_dir: Path,
    *,
    remote: str,
    remote_path: str,
    dry_run: bool = False,
    transfer_flags: list[str] | None = None,
) -> int:
    exe = rclone_path()
    if not exe:
        logger.error("Không tìm thấy rclone trong PATH")
        return 2
    remote_name = remote.split(":", 1)[0]
    target = f"{remote_name}:{remote_path.strip('/')}"
    cmd = [exe, "copy", str(staging_dir), target, "--fast-list", "--create-empty-src-dirs"]
    cmd.extend(transfer_flags or ["--transfers", "24", "--checkers", "48"])
    if dry_run:
        cmd.append("--dry-run")
    logger.info("Chạy: %s", " ".join(cmd))
    result = subprocess.run(cmd, check=False)
    if result.returncode == 0:
        logger.info("Upload rclone xong -> %s", target)
    else:
        logger.error("rclone trả về mã lỗi %d", result.returncode)
    return result.returncode


def upload_to_folder(
    staging_dir: Path,
    *,
    drive_dir: str,
    remote_path: str,
    dry_run: bool = False,
) -> int:
    target_root = Path(drive_dir).expanduser() / remote_path.strip("/")
    if dry_run:
        logger.info("[dry-run] Sẽ copy %s -> %s", staging_dir, target_root)
        return 0
    try:
        files, total_bytes = copy_tree(staging_dir, target_root)
    except Exception as exc:  # noqa: BLE001
        logger.error("Copy vào thư mục Drive lỗi: %s", exc)
        return 1
    logger.info(
        "Đồng bộ thư mục Drive xong: %d file, %.2f MB -> %s",
        files,
        total_bytes / 1024 / 1024,
        target_root,
    )
    return 0


def _dir_size(path: Path) -> int:
    total = 0
    for item in path.rglob("*"):
        if item.is_file():
            try:
                total += item.stat().st_size
            except OSError:
                pass
    return total


def prune_uploaded_articles(
    staging_dir: Path,
    output_dir: Path,
    state_db: str | Path = DEFAULT_STATE_DB,
) -> dict[str, Any]:
    """Xoá bài đã upload thành công khỏi staging + output để giải phóng ổ tạm.

    Chỉ xoá bản output khi ``manifest.json`` không đổi so với bản đã upload
    (tránh xoá bài đang được crawler ghi tiếp). Đồng thời ghi article_id vào
    SQLite để các vòng crawl sau không cào lại.
    """
    staging_dir = Path(staging_dir).resolve()
    output_dir = Path(output_dir).resolve()
    articles_root = staging_dir / "articles"
    if not articles_root.exists():
        return {
            "staged_removed": 0,
            "output_removed": 0,
            "bytes_freed": 0,
            "articles_marked": 0,
        }

    staged_dirs = [
        path
        for path in articles_root.rglob("*")
        if path.is_dir() and (path / "manifest.json").exists()
    ]
    store = LocalSeenStore(state_db)
    staged_removed = 0
    output_removed = 0
    bytes_freed = 0
    marked = 0
    try:
        for staged in staged_dirs:
            manifest_path = staged / "manifest.json"
            try:
                st = manifest_path.stat()
            except OSError:
                continue
            manifest = read_json(manifest_path) or {}
            article = read_json(staged / "article.json") or {}
            source = _source_from(
                ((article.get("source") or {}).get("site_name")) or "",
                manifest.get("url", ""),
            )
            url = manifest.get("url") or (article.get("source") or {}).get("url") or ""
            article_id = str(
                manifest.get("article_id")
                or (article.get("source") or {}).get("article_id")
                or staged.name.split("_", 1)[0]
            )

            staged_size = _dir_size(staged)
            try:
                shutil.rmtree(staged)
            except OSError as exc:
                logger.warning("Không xoá được staging %s: %s", staged, exc)
                continue
            staged_removed += 1
            bytes_freed += staged_size

            # Dọn thư mục cha rỗng (date=..., source=...)
            parent = staged.parent
            while parent != articles_root and parent.exists():
                try:
                    if any(parent.iterdir()):
                        break
                    parent.rmdir()
                except OSError:
                    break
                parent = parent.parent

            out_dir = output_dir / staged.name
            out_manifest = out_dir / "manifest.json"
            if out_manifest.exists():
                try:
                    ost = out_manifest.stat()
                    if ost.st_size == st.st_size and abs(ost.st_mtime - st.st_mtime) <= 3.0:
                        out_size = _dir_size(out_dir)
                        shutil.rmtree(out_dir)
                        output_removed += 1
                        bytes_freed += out_size
                except OSError as exc:
                    logger.warning("Không xoá được output %s: %s", out_dir, exc)

            store.mark(
                {
                    "article_id": article_id,
                    "url": url,
                    "source": source,
                }
            )
            marked += 1
    finally:
        store.close()

    result = {
        "staged_removed": staged_removed,
        "output_removed": output_removed,
        "bytes_freed": bytes_freed,
        "articles_marked": marked,
    }
    logger.info(
        "Prune sau upload: xoá %d bản staging + %d bài khỏi output, giải phóng %.2f MB, ghi nhận %d article_id",
        staged_removed,
        output_removed,
        bytes_freed / 1024 / 1024,
        marked,
    )
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bố cục output crawl và đồng bộ lên Google Drive (rclone hoặc thư mục mount)."
    )
    parser.add_argument(
        "--source",
        default=DEFAULT_OUTPUT_DIR,
        help=f"Thư mục output crawl (mặc định: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--staging",
        default=DEFAULT_STAGING_DIR,
        help=f"Thư mục staging bố cục trước khi upload (mặc định: {DEFAULT_STAGING_DIR})",
    )
    parser.add_argument(
        "--lakehouse-dir",
        default=os.getenv("LAKEHOUSE_WORKSPACE", "/workspace"),
        help="Thư mục workspace lakehouse chứa backfill_cache/state (nếu có)",
    )
    parser.add_argument(
        "--backend",
        choices=("auto", "rclone", "folder"),
        default=os.getenv("DRIVE_BACKEND", "auto"),
        help="Backend upload: rclone, folder (Google Drive mount) hoặc auto",
    )
    parser.add_argument(
        "--rclone-remote",
        default=DEFAULT_RCLONE_REMOTE,
        help="Tên remote rclone (mặc định: gdrive)",
    )
    parser.add_argument(
        "--remote-path",
        default=DEFAULT_REMOTE_PATH,
        help="Đường dẫn trên Drive (mặc định: VietnamNewsLakehouse/output)",
    )
    parser.add_argument(
        "--drive-dir",
        default=DEFAULT_DRIVE_DIR,
        help="Thư mục Google Drive đã mount (backend=folder)",
    )
    parser.add_argument(
        "--organize-only",
        action="store_true",
        help="Chỉ bố cục staging + tạo manifest, không upload",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Không upload thật, chỉ in lệnh/kế hoạch",
    )
    parser.add_argument(
        "--checksums",
        action="store_true",
        help="Tạo catalog/checksums.sha256 cho toàn bộ staging",
    )
    parser.add_argument(
        "--max-articles",
        type=int,
        default=int(os.getenv("SYNC_MAX_ARTICLES", "500")),
        help="Số bài tối đa mỗi batch sync; 0 = không giới hạn (mặc định 500)",
    )
    parser.add_argument(
        "--keep-local",
        action="store_true",
        help="Không xoá bài local sau khi upload Drive thành công (mặc định: xoá)",
    )
    parser.add_argument(
        "--state-db",
        default=os.getenv("CRAWL_STATE_DB", DEFAULT_STATE_DB),
        help="SQLite lưu article_id đã cào (để không cào lại bài đã xoá khỏi ổ tạm)",
    )
    parser.add_argument(
        "--rclone-flag",
        action="append",
        default=[],
        help="Thêm flag cho rclone (có thể lặp lại), vd: --rclone-flag=--drive-use-trash=false",
    )
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    staging = Path(args.staging)
    staging.mkdir(parents=True, exist_ok=True)
    lock_handle = (staging / ".sync_to_drive.lock").open("w", encoding="utf-8")
    try:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.warning("Đang có tiến trình sync_to_drive khác chạy — bỏ qua lần này")
        lock_handle.close()
        return 0
    lock_handle.write(str(os.getpid()))
    lock_handle.flush()

    backend_info = detect_drive_backend(
        args.backend,
        rclone_remote=args.rclone_remote,
        remote_path=args.remote_path,
        drive_dir=args.drive_dir,
    )

    lakehouse = Path(args.lakehouse_dir) if args.lakehouse_dir else None
    manifest = organize_output(
        Path(args.source),
        staging,
        lakehouse_dir=lakehouse if lakehouse and lakehouse.exists() else None,
        checksums=args.checksums,
        backend_info=backend_info,
        max_articles=args.max_articles,
    )

    if args.organize_only:
        print(json.dumps(manifest, ensure_ascii=False, indent=2))
        return 0

    if not backend_info.get("available"):
        logger.error("Chưa cấu hình được Drive để upload: %s", backend_info.get("reason"))
        logger.error("Hướng dẫn: %s", backend_info.get("hint"))
        logger.info("Output đã được bố cục sẵn tại: %s", staging.resolve())
        return 2

    if backend_info["backend"] == "rclone":
        details = backend_info["details"]
        rc = upload_with_rclone(
            staging,
            remote=details["remote"],
            remote_path=details["remote_path"],
            dry_run=args.dry_run,
            transfer_flags=args.rclone_flag or None,
        )
    else:
        rc = upload_to_folder(
            staging,
            drive_dir=backend_info["details"]["drive_dir"],
            remote_path=backend_info["details"]["remote_path"],
            dry_run=args.dry_run,
        )

    if rc == 0 and not args.dry_run and not args.keep_local:
        prune_uploaded_articles(staging, Path(args.source), args.state_db)
    elif rc == 0 and args.keep_local:
        logger.info("--keep-local: giữ nguyên bài local sau khi upload")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
