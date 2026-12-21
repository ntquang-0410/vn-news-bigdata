"""Layer 1 Packer theo AGENTS.md 5.2/5.4.

- Chỉ đọc ``article.json``, ``comments.json``, ``page.html`` của từng folder bài.
- Gom mỗi ``batch_size`` (mặc định 1.000) bài thành 1 file Parquet Snappy.
- Đường dẫn ADLS: ``bronze/backfill/source=<source>/batch_<ts>_<idx>.parquet``.
- Không nhúng ảnh nhị phân; giữ URL ảnh trong JSON payload.
"""

from __future__ import annotations

import json
import logging
import re
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

from .compact import (
    compact_from_archive_dir,
    global_article_id,
    source_article_id_from_url,
    source_from_url,
)
from .config import (
    ADLS_BACKFILL_PREFIX,
    BACKFILL_CACHE_DIR,
    BACKFILL_INPUT_DIR,
    PACKER_BATCH_SIZE_DEFAULT,
    now_vn,
)

logger = logging.getLogger("crawler.packer")

PACKER_PARQUET_FIELDS: tuple[str, ...] = (
    "global_article_id",
    "source_article_id",
    "source",
    "published_date",
    "category_slug",
    "crawled_at",
    "ingest_mode",
    "article_json",
    "comments_json",
    "raw_html",
    "payload_json",
)
PACKER_PARQUET_SCHEMA = pa.schema([(f, pa.string()) for f in PACKER_PARQUET_FIELDS])


def _build_packer_row(
    payload: dict[str, Any],
    *,
    article_json: str = "",
    comments_json: str = "",
    raw_html: str = "",
) -> dict[str, str]:
    """Tạo ngay 1 row 11 cột string (không giữ payload dict lớn trên RAM khi gom lô)."""
    article = payload.get("article") if isinstance(payload.get("article"), dict) else {}
    category = payload.get("category") if isinstance(payload.get("category"), dict) else {}
    published = str(article.get("published_at_iso") or "")
    return {
        "global_article_id": str(payload.get("global_article_id") or ""),
        "source_article_id": str(payload.get("source_article_id") or ""),
        "source": str(payload.get("source") or ""),
        "published_date": published[:10] if published else "undated",
        "category_slug": str(category.get("slug") or ""),
        "crawled_at": str(payload.get("crawled_at") or ""),
        "ingest_mode": str(payload.get("ingest_mode") or "backfill"),
        "article_json": str(article_json or ""),
        "comments_json": str(comments_json or ""),
        "raw_html": str(raw_html or ""),
        "payload_json": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
    }


def _row_for_parquet(record: dict[str, Any]) -> dict[str, str]:
    if (
        isinstance(record.get("payload_json"), str)
        and all(field in record for field in PACKER_PARQUET_FIELDS)
    ):
        return {field: str(record.get(field) or "") for field in PACKER_PARQUET_FIELDS}
    payload = record.get("payload") if isinstance(record.get("payload"), dict) else record
    article = payload.get("article") if isinstance(payload.get("article"), dict) else {}
    category = payload.get("category") if isinstance(payload.get("category"), dict) else {}
    published = str(article.get("published_at_iso") or "")
    raw_html = str(record.get("raw_html") or "") if isinstance(record.get("raw_html"), str) else ""
    article_json = (
        str(record.get("article_json") or "")
        if isinstance(record.get("article_json"), str)
        else ""
    )
    comments_json = (
        str(record.get("comments_json") or "")
        if isinstance(record.get("comments_json"), str)
        else ""
    )
    return {
        "global_article_id": str(payload.get("global_article_id") or ""),
        "source_article_id": str(payload.get("source_article_id") or ""),
        "source": str(payload.get("source") or ""),
        "published_date": published[:10] if published else "undated",
        "category_slug": str(category.get("slug") or ""),
        "crawled_at": str(payload.get("crawled_at") or ""),
        "ingest_mode": str(payload.get("ingest_mode") or "backfill"),
        "article_json": article_json,
        "comments_json": comments_json,
        "raw_html": raw_html,
        "payload_json": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
    }


def write_packer_parquet(records: Iterable[dict[str, Any]], path: str | Path) -> Path:
    """Ghi danh sách record compact/archive thành Parquet Snappy cho Bronze."""
    rows: dict[str, list[str]] = {f: [] for f in PACKER_PARQUET_FIELDS}
    count = 0
    for record in records:
        row = _row_for_parquet(record)
        for field in PACKER_PARQUET_FIELDS:
            rows[field].append(row[field])
        count += 1
    if count == 0:
        raise ValueError("Không có bài để ghi Parquet")
    table = pa.table(rows, schema=PACKER_PARQUET_SCHEMA)
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, str(target), compression="snappy")
    return target


def discover_archive_article_dirs(
    input_dir: str | Path,
    *,
    limit: int = 0,
) -> list[Path]:
    """Tìm folder bài đã crawl bằng article.json (bỏ qua manifest/metadata...).

    Kho USB hiện tại có cấu trúc phẳng ``1 bài = 1 folder con trực tiếp``, nên ưu tiên
    quét ``iterdir()`` (tránh ``rglob`` đệ quy qua hàng trăm nghìn file ảnh trên USB).
    Chỉ fallback ``rglob`` cho archive lồng nhau khi không có folder con trực tiếp.
    """
    root = Path(input_dir)
    if not root.exists():
        return []
    dirs: list[Path] = []
    seen: set[Path] = set()
    try:
        direct_entries = sorted(root.iterdir(), key=lambda p: p.name)
    except OSError:
        direct_entries = []
    # Folder bài trên USB có dạng <source_article_id>_<slug>; lọc theo tên từ
    # readdir/getdents, KHÔNG gọi stat/is_dir/is_file từng entry để tránh 22k random seek USB.
    folder_re = re.compile(r"^\d+_")
    for entry in direct_entries:
        name = entry.name
        if not folder_re.match(name):
            continue
        dirs.append(entry)
        if limit and len(dirs) >= limit:
            return dirs
    if dirs:
        return dirs
    for path in sorted(root.rglob("article.json")):
        parent = path.parent
        if parent == root or parent in seen:
            continue
        seen.add(parent)
        dirs.append(parent)
        if limit and len(dirs) >= limit:
            break
    return dirs


def _read_optional_text(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def _read_json_with_text(path: Path) -> tuple[str, dict[str, Any]]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return "", {}
    try:
        data = json.loads(text)
    except Exception:  # noqa: BLE001
        return text, {}
    return text, data if isinstance(data, dict) else {}


def _read_archive_meta(article_dir: Path) -> dict[str, Any] | None:
    """Đọc article.json 1 lần -> metadata nguồn + global_article_id để lọc/skip-seen sớm."""
    article_text, bundle = _read_json_with_text(article_dir / "article.json")
    if not bundle:
        return None
    source_meta = bundle.get("source") if isinstance(bundle.get("source"), dict) else {}
    url = str(source_meta.get("url") or "")
    if not url:
        return None
    source = str(source_meta.get("site_name") or "") or source_from_url(url)
    aid = str(
        source_meta.get("article_id")
        or article_dir.name.split("_", 1)[0]
        or source_article_id_from_url(source, url)
    )
    return {
        "article_text": article_text,
        "bundle": bundle,
        "source": source,
        "url": url,
        "global_article_id": global_article_id(source, aid),
    }


def pack_archive(
    input_dir: str | Path = BACKFILL_INPUT_DIR,
    cache_dir: str | Path = BACKFILL_CACHE_DIR,
    *,
    batch_size: int = PACKER_BATCH_SIZE_DEFAULT,
    limit: int = 0,
    per_source_limit: int = 0,
    sources: set[str] | None = None,
    run_ts: str | None = None,
    key_prefix: str = ADLS_BACKFILL_PREFIX,
    seen_store: Any | None = None,
    skip_seen: bool = False,
    batch_sink: Callable[[dict[str, Any]], None] | None = None,
) -> list[dict[str, Any]]:
    """Đọc archive USB/Drive, đóng gói mỗi batch_size bài / file Parquet.

    - ``limit`` giới hạn tổng số bài hợp lệ mới được chọn (sau lọc nguồn).
    - ``per_source_limit`` giới hạn số bài tối đa cho mỗi đầu báo (0 = không giới hạn).
    - ``skip_seen`` + ``seen_store``: bỏ qua global_article_id đã có trong seen_urls.db.
    - ``batch_sink``: callback nhận batch ngay khi ghi xong để upload/mark-seen streaming.
    """
    batch_size = max(1, int(batch_size))
    limit = max(0, int(limit or 0))
    per_source_limit = max(0, int(per_source_limit or 0))
    cache_root = Path(cache_dir) / "backfill"
    cache_root.mkdir(parents=True, exist_ok=True)
    run_ts = run_ts or now_vn().strftime("%Y%m%d_%H%M%S")
    dirs = discover_archive_article_dirs(input_dir)
    known_ids: set[str] = set()
    if skip_seen and seen_store is not None:
        known_ids = seen_store.all_ids()
    logger.info(
        "Packer tìm thấy %d folder bài trong %s (batch_size=%d, skip_seen=%s, seen=%d)",
        len(dirs),
        input_dir,
        batch_size,
        bool(skip_seen),
        len(known_ids),
    )

    buffers: dict[str, list[dict[str, Any]]] = defaultdict(list)
    batch_idx_by_source: dict[str, int] = defaultdict(int)
    seen_ids: set[str] = set()
    skipped = 0
    skipped_seen = 0
    totals: dict[str, int] = defaultdict(int)
    batches: list[dict[str, Any]] = []

    def flush(source: str) -> None:
        buf = buffers.get(source) or []
        if not buf:
            return
        batch_idx_by_source[source] += 1
        idx = batch_idx_by_source[source]
        filename = f"batch_{run_ts}_{idx:04d}.parquet"
        local_path = cache_root / f"source={source}" / filename
        write_packer_parquet(buf, local_path)
        key = f"{key_prefix.strip('/')}/source={source}/{filename}"
        size_bytes = local_path.stat().st_size
        seen_records = [
            {
                "global_article_id": str(row.get("_gid") or row.get("global_article_id") or ""),
                "url": str(row.get("_url") or ""),
                "source": str(row.get("source") or source),
                "ingest_mode": str(row.get("ingest_mode") or "backfill"),
                "title": str(row.get("_title") or ""),
            }
            for row in buf
        ]
        batch = {
            "source": source,
            "batch_idx": idx,
            "local_path": str(local_path),
            "key": key,
            "count": len(buf),
            "bytes": size_bytes,
            "run_ts": run_ts,
            "seen_records": seen_records,
        }
        logger.info(
            "Packer [%s] batch #%d: %d bài | %.1f KB | %s",
            source,
            idx,
            len(buf),
            size_bytes / 1024,
            local_path,
        )
        if batch_sink is not None:
            batch_sink(batch)
        batches.append(batch)
        buffers[source] = []

    for article_dir in dirs:
        if limit and len(seen_ids) >= limit:
            break
        meta = _read_archive_meta(article_dir)
        if not meta:
            skipped += 1
            continue
        source = str(meta["source"] or "unknown")
        if sources and source not in sources:
            continue
        if per_source_limit and totals[source] >= per_source_limit:
            continue
        gid = str(meta["global_article_id"] or "")
        if not gid:
            skipped += 1
            continue
        if gid in seen_ids:
            skipped += 1
            continue
        if skip_seen and gid in known_ids:
            skipped_seen += 1
            continue
        comments_text, comments = _read_json_with_text(article_dir / "comments.json")
        raw_html = _read_optional_text(article_dir / "page.html")
        try:
            payload = compact_from_archive_dir(
                article_dir,
                mode="backfill",
                bundle=meta["bundle"],
                comments=comments,
            )
        except Exception as exc:  # noqa: BLE001
            skipped += 1
            logger.warning("Bỏ qua bài lỗi %s: %s", article_dir, exc)
            continue
        if not payload:
            skipped += 1
            continue
        gid = str(payload.get("global_article_id") or gid)
        if not gid or gid in seen_ids:
            skipped += 1
            continue
        if skip_seen and gid in known_ids:
            skipped_seen += 1
            continue
        seen_ids.add(gid)
        totals[source] += 1
        row = _build_packer_row(
            payload,
            article_json=meta["article_text"],
            comments_json=comments_text,
            raw_html=raw_html,
        )
        row["_gid"] = gid
        row["_url"] = str(payload.get("url") or meta["url"])
        article_obj = payload.get("article") if isinstance(payload.get("article"), dict) else {}
        row["_title"] = str(article_obj.get("title") or "")
        buffers[source].append(row)
        if len(buffers[source]) >= batch_size:
            flush(source)

    for source in sorted(buffers):
        flush(source)
    logger.info(
        "Packer xong: %d bài mới -> %d file Parquet (bỏ qua lỗi/trùng=%d, bỏ qua seen=%d) "
        "| theo nguồn: %s | per_source_limit=%d",
        len(seen_ids),
        len(batches),
        skipped,
        skipped_seen,
        dict(totals),
        per_source_limit,
    )
    return batches
