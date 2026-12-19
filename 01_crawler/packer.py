"""Layer 1 Packer theo AGENTS.md 5.2/5.4.

- Chỉ đọc ``article.json``, ``comments.json``, ``page.html`` của từng folder bài.
- Gom mỗi ``batch_size`` (mặc định 1.000) bài thành 1 file Parquet Snappy.
- Đường dẫn ADLS: ``bronze/backfill/source=<source>/batch_<ts>_<idx>.parquet``.
- Không nhúng ảnh nhị phân; giữ URL ảnh trong JSON payload.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

from .compact import compact_from_archive_dir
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


def _row_for_parquet(record: dict[str, Any]) -> dict[str, str]:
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
    """Tìm folder bài đã crawl bằng article.json (bỏ qua manifest/metadata...)."""
    root = Path(input_dir)
    if not root.exists():
        return []
    dirs: list[Path] = []
    seen: set[Path] = set()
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


def pack_archive(
    input_dir: str | Path = BACKFILL_INPUT_DIR,
    cache_dir: str | Path = BACKFILL_CACHE_DIR,
    *,
    batch_size: int = PACKER_BATCH_SIZE_DEFAULT,
    limit: int = 0,
    sources: set[str] | None = None,
    run_ts: str | None = None,
    key_prefix: str = ADLS_BACKFILL_PREFIX,
) -> list[dict[str, Any]]:
    """Đọc archive USB/Drive, đóng gói mỗi batch_size bài / file Parquet."""
    batch_size = max(1, int(batch_size))
    cache_root = Path(cache_dir) / "backfill"
    cache_root.mkdir(parents=True, exist_ok=True)
    run_ts = run_ts or now_vn().strftime("%Y%m%d_%H%M%S")
    dirs = discover_archive_article_dirs(input_dir, limit=limit)
    logger.info(
        "Packer tìm thấy %d folder bài trong %s (batch_size=%d)",
        len(dirs),
        input_dir,
        batch_size,
    )

    buffers: dict[str, list[dict[str, Any]]] = defaultdict(list)
    batch_idx_by_source: dict[str, int] = defaultdict(int)
    seen_ids: set[str] = set()
    skipped = 0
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
        key = (
            f"{key_prefix.strip('/')}/source={source}/{filename}"
        )
        batches.append(
            {
                "source": source,
                "batch_idx": idx,
                "local_path": str(local_path),
                "key": key,
                "count": len(buf),
                "bytes": local_path.stat().st_size,
                "run_ts": run_ts,
            }
        )
        logger.info(
            "Packer [%s] batch #%d: %d bài | %.1f KB | %s",
            source,
            idx,
            len(buf),
            local_path.stat().st_size / 1024,
            local_path,
        )
        buffers[source] = []

    for article_dir in dirs:
        try:
            payload = compact_from_archive_dir(article_dir, mode="backfill")
        except Exception as exc:  # noqa: BLE001
            skipped += 1
            logger.warning("Bỏ qua bài lỗi %s: %s", article_dir, exc)
            continue
        if not payload:
            skipped += 1
            continue
        source = str(payload.get("source") or "unknown")
        if sources and source not in sources:
            continue
        gid = str(payload.get("global_article_id") or "")
        if not gid or gid in seen_ids:
            skipped += 1
            continue
        seen_ids.add(gid)
        totals[source] += 1
        # AGENTS.md 5.2: chỉ đọc thêm comments.json + page.html (article.json đã đọc)
        record = {
            "payload": payload,
            "article_json": _read_optional_text(article_dir / "article.json"),
            "comments_json": _read_optional_text(article_dir / "comments.json"),
            "raw_html": _read_optional_text(article_dir / "page.html"),
        }
        buffers[source].append(record)
        if len(buffers[source]) >= batch_size:
            flush(source)

    for source in sorted(buffers):
        flush(source)
    logger.info(
        "Packer xong: %d bài -> %d file Parquet (bỏ qua %d) | theo nguồn: %s",
        len(seen_ids),
        len(batches),
        skipped,
        dict(totals),
    )
    return batches
