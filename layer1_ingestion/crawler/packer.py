"""Layer 1 Packer: gom archive USB/Drive thành Parquet batch 1.000 bài.

Mục đích: tránh Small Files khi backfill lên ADLS Gen2 — mỗi batch 1.000 bài
chỉ tạo 1 file Parquet Snappy, 1 dòng = 1 JSON compact bundle.
"""

from __future__ import annotations

import json
import logging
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
    "payload_json",
)
PACKER_PARQUET_SCHEMA = pa.schema([(f, pa.string()) for f in PACKER_PARQUET_FIELDS])


def write_packer_parquet(records: Iterable[dict[str, Any]], path: str | Path) -> Path:
    """Ghi danh sách compact payload thành Parquet Snappy cho Bronze."""
    rows: dict[str, list[str]] = {f: [] for f in PACKER_PARQUET_FIELDS}
    count = 0
    for record in records:
        payload = (
            record.get("payload")
            if isinstance(record.get("payload"), dict)
            else record
        )
        category = payload.get("category") if isinstance(payload.get("category"), dict) else {}
        rows["global_article_id"].append(str(payload.get("global_article_id") or ""))
        rows["source_article_id"].append(str(payload.get("source_article_id") or ""))
        rows["source"].append(str(payload.get("source") or ""))
        rows["published_date"].append(str(payload.get("published_date") or "undated"))
        rows["category_slug"].append(str(category.get("slug") or ""))
        rows["crawled_at"].append(str(payload.get("crawled_at") or ""))
        rows["ingest_mode"].append(str(payload.get("ingest_mode") or "backfill"))
        rows["payload_json"].append(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        )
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
    """Tìm các folder bài đã crawl (có manifest.json/article.json) dưới input_dir."""
    root = Path(input_dir)
    if not root.exists():
        return []
    found: list[Path] = []
    seen: set[Path] = set()
    # Ưu tiên manifest.json; fallback article.json nếu archive thiếu manifest.
    for filename in ("manifest.json", "article.json"):
        for path in root.rglob(filename):
            parent = path.parent
            if parent in seen:
                continue
            if parent == root:
                continue
            seen.add(parent)
            found.append(parent)
            if limit and len(found) >= limit:
                return found
    return found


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
    """Đọc archive USB/Drive và ghi các file Parquet batch local mirror.

    Trả về list metadata của từng batch: local_path, key, count, bytes...
    """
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

    batches: list[dict[str, Any]] = []
    buffer: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    skipped = 0
    batch_idx = 0

    def flush() -> None:
        nonlocal buffer, batch_idx
        if not buffer:
            return
        batch_idx += 1
        filename = f"batch_{run_ts}_{batch_idx:04d}.parquet"
        local_path = cache_root / filename
        write_packer_parquet(buffer, local_path)
        key = f"{key_prefix.strip('/')}/{filename}"
        batches.append(
            {
                "batch_idx": batch_idx,
                "local_path": str(local_path),
                "key": key,
                "count": len(buffer),
                "bytes": local_path.stat().st_size,
                "run_ts": run_ts,
            }
        )
        logger.info(
            "Packer batch #%d: %d bài | %.1f KB | %s",
            batch_idx,
            len(buffer),
            local_path.stat().st_size / 1024,
            local_path,
        )
        buffer = []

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
        if sources and payload.get("source") not in sources:
            continue
        gid = str(payload.get("global_article_id") or "")
        if not gid or gid in seen_ids:
            skipped += 1
            continue
        seen_ids.add(gid)
        buffer.append(payload)
        if len(buffer) >= batch_size:
            flush()
    flush()
    logger.info(
        "Packer xong: %d bài -> %d file Parquet (bỏ qua %d)",
        len(seen_ids),
        len(batches),
        skipped,
    )
    return batches
