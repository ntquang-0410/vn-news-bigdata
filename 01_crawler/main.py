#!/usr/bin/env python3
"""Entrypoint container crawler - Vietnam News Data Lakehouse.

3 chế độ:
  python main.py --mode rss
  python main.py --mode backfill --limit 50000 --batch-size 1000
  python main.py --mode replay --count 5000 --rate 200
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import logging
import os
import random
import sys
import time
from pathlib import Path
from typing import Any, Iterable

import polars as pl

try:
    from .config import (
        ALL_SOURCES,
        BACKFILL_BATCH_SIZE_DEFAULT,
        BACKFILL_CACHE_DIR,
        BACKFILL_INPUT_DIR,
        BACKFILL_LIMIT_DEFAULT,
        FETCH_CONCURRENCY,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        MAX_PAGES_PER_CATEGORY,
        REPLAY_COUNT_DEFAULT,
        REPLAY_RATE_DEFAULT,
        REQUEST_RETRIES,
        REQUEST_TIMEOUT,
        RSS_INTERVAL_DEFAULT,
        S3_BACKFILL_PREFIX,
        S3_BUCKET,
        S3_ENDPOINT,
        SCHEMA_FIELDS,
        SOURCE_CONFIGS,
        STATE_DB_PATH,
        STORAGE_BACKEND,
        all_rss_feeds,
        get_source_config,
        now_vn,
        now_vn_iso,
    )
    from .scraper import (
        NewsScraper,
        article_id_for,
        clean_url,
    )
    from .storage import (
        SeenStore,
        S3Storage,
        create_kafka_producer,
        flush_producer,
        produce_record,
        upload_backfill_batch,
    )
    from .compact import (
        build_compact_payload,
        compact_from_legacy_record,
        global_article_id,
        source_article_id_from_url,
        source_from_url,
    )
    from .packer import pack_archive
    from .adls_storage import backfill_prefix_for, create_lake_storage
except ImportError:  # chạy trực tiếp legacy (ưu tiên package -m crawler.main)
    from config import (  # type: ignore[no-redef]
        ALL_SOURCES,
        BACKFILL_BATCH_SIZE_DEFAULT,
        BACKFILL_CACHE_DIR,
        BACKFILL_INPUT_DIR,
        BACKFILL_LIMIT_DEFAULT,
        FETCH_CONCURRENCY,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        MAX_PAGES_PER_CATEGORY,
        REPLAY_COUNT_DEFAULT,
        REPLAY_RATE_DEFAULT,
        REQUEST_RETRIES,
        REQUEST_TIMEOUT,
        RSS_INTERVAL_DEFAULT,
        S3_BACKFILL_PREFIX,
        S3_BUCKET,
        S3_ENDPOINT,
        SCHEMA_FIELDS,
        SOURCE_CONFIGS,
        STATE_DB_PATH,
        STORAGE_BACKEND,
        all_rss_feeds,
        get_source_config,
        now_vn,
        now_vn_iso,
    )
    from scraper import (  # type: ignore[no-redef]
        NewsScraper,
        article_id_for,
        clean_url,
    )
    from storage import (  # type: ignore[no-redef]
        SeenStore,
        S3Storage,
        create_kafka_producer,
        flush_producer,
        produce_record,
        upload_backfill_batch,
    )
    from compact import (  # type: ignore[no-redef]
        build_compact_payload,
        compact_from_legacy_record,
        global_article_id,
        source_article_id_from_url,
        source_from_url,
    )
    from packer import pack_archive  # type: ignore[no-redef]
    from adls_storage import (  # type: ignore[no-redef]
        backfill_prefix_for,
        create_lake_storage,
    )

logger = logging.getLogger("crawler.main")


# ---------------------------------------------------------------------------
# Tiện ích chung
# ---------------------------------------------------------------------------


def setup_logging() -> None:
    level = os.getenv("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)-16s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    for noisy in (
        "httpx",
        "httpcore",
        "kafka",
        "botocore",
        "urllib3",
        "azure",
        "azure.core",
        "azure.storage",
    ):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def parse_sources(value: str) -> list[str]:
    sources = [part.strip().lower() for part in value.split(",") if part.strip()]
    for source in sources:
        if source not in SOURCE_CONFIGS:
            raise SystemExit(
                f"Source không hợp lệ: {source}. Chọn trong {', '.join(ALL_SOURCES)}"
            )
    return sources or list(ALL_SOURCES)


def _chunks(items: list[Any], size: int) -> Iterable[list[Any]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _per_source_limits(limit: int, sources: list[str]) -> dict[str, int]:
    count = len(sources)
    base, remainder = divmod(max(0, limit), count)
    return {
        source: base + (1 if idx < remainder else 0)
        for idx, source in enumerate(sources)
    }


def _produce_with_retry(
    producer: Any,
    topic: str,
    record: dict[str, Any],
    *,
    attempts: int = 3,
) -> None:
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            produce_record(producer, topic, record, wait=True)
            return
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            logger.warning(
                "Gửi Kafka lỗi (lần %d/%d) cho %s: %s",
                attempt,
                attempts,
                record.get("article_id"),
                exc,
            )
            time.sleep(min(2 * attempt, 5))
    raise RuntimeError(f"Không gửi được record lên Kafka: {last_error}")


# ---------------------------------------------------------------------------
# Mode 1: RSS
# ---------------------------------------------------------------------------


async def _rss_round(
    scraper: NewsScraper,
    feeds: list[Any],
    seen: SeenStore,
    producer: Any,
    topic: str,
    concurrency: int,
) -> tuple[int, int, int]:
    results = await asyncio.gather(
        *(scraper.fetch_rss(feed) for feed in feeds), return_exceptions=True
    )

    candidates: dict[str, dict[str, Any]] = {}
    generic_categories = {"tin mới nhất", "trang chủ"}
    feed_errors = 0
    for feed, result in zip(feeds, results):
        if isinstance(result, BaseException):
            feed_errors += 1
            logger.warning("Lỗi RSS %s: %s", feed.url, result)
            continue
        for item in result:
            url = clean_url(item["url"])
            if not url:
                continue
            # Bỏ link không phải bài viết (trang chủ, video, ...)
            cfg = SOURCE_CONFIGS.get(item["source"])
            if cfg is not None and not cfg.matches_article(url):
                continue
            item["url"] = url
            item_source = str(item.get("source") or "")
            article_key = global_article_id(
                item_source, source_article_id_from_url(item_source, url)
            )
            existing = candidates.get(article_key)
            if existing is None:
                candidates[article_key] = item
                continue
            # Nếu bài xuất hiện ở cả feed "Tin mới nhất" lẫn chuyên mục cụ thể,
            # ưu tiên category cụ thể hơn.
            old_cat = str(existing.get("category_raw", "")).casefold()
            new_cat = str(item.get("category_raw", "")).casefold()
            if old_cat in generic_categories and new_cat not in generic_categories:
                candidates[article_key] = item

    if not candidates:
        logger.info("RSS: không có bài mới trong vòng này")
        return 0, 0, feed_errors

    already = seen.seen_ids(candidates.keys())
    new_items = [
        item
        for article_key, item in candidates.items()
        if article_key not in already
    ]
    logger.info(
        "RSS: %d entry duy nhất, %d bài mới (đã bỏ qua %d bài đã thấy)",
        len(candidates),
        len(new_items),
        len(already),
    )

    sent = 0
    failed = 0
    async for record, error_item in scraper.fetch_articles(
        new_items, concurrency=concurrency
    ):
        if error_item is not None:
            failed += 1
            logger.warning(
                "Tải bài lỗi: %s (%s)",
                error_item.get("url"),
                error_item.get("error"),
            )
            continue
        assert record is not None
        payload = compact_from_legacy_record(record)
        try:
            _produce_with_retry(producer, topic, payload)
            seen.mark(payload)
            sent += 1
        except Exception as exc:  # noqa: BLE001
            failed += 1
            logger.error(
                "Không gửi được bài %s: %s",
                payload.get("global_article_id") or payload.get("url"),
                exc,
            )

    flush_producer(producer, timeout=120)
    return sent, failed, feed_errors


# ---------------------------------------------------------------------------
# Mode LIVE-ONE: single --url (RAM-only, compact JSON ~20KB -> Kafka)
# ---------------------------------------------------------------------------


async def _single_comments(html: str, url: str, *, max_pages: int = 100) -> dict[str, Any] | None:
    """Lấy bình luận cho single mode (chạy sync fetcher trong thread)."""
    from .comments import fetch_comments
    from .extractor import extract_page
    from .fetcher import Fetcher

    data = extract_page(html, url)
    article_id = data["source"].get("article_id")
    if not article_id:
        return None
    config = data.get("comments_config") or {}
    site_name = data["source"].get("site_name")
    site_id = (
        config.get("site_id")
        or data["meta"]["lookup"].get("tt_site_id_new")
        or 1003497
    )
    object_type = int(config.get("article_type") or 1)
    fetcher = Fetcher(timeout=REQUEST_TIMEOUT, retries=REQUEST_RETRIES, delay=0.0)
    return await asyncio.to_thread(
        fetch_comments,
        fetcher,
        site_name=site_name,
        article_id=article_id,
        site_id=site_id,
        object_type=object_type,
        max_pages=max_pages,
        referer=url,
    )


async def run_single(args: argparse.Namespace) -> int:
    if not args.url:
        logger.error("Mode single cần --url \"https://...\"")
        return 2
    url = clean_url(args.url)
    if not url:
        logger.error("URL không hợp lệ: %s", args.url)
        return 2
    source = source_from_url(url)
    logger.info("=== MODE SINGLE === url=%s source=%s", url, source)
    seen = SeenStore(args.state_db)
    producer = None
    try:
        async with NewsScraper() as scraper:
            html = await scraper.fetch_text(url)
        comments = None
        if not args.no_comments:
            try:
                comments = await _single_comments(
                    html, url, max_pages=args.max_comment_pages
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("Không lấy được comments single: %s", exc)
        payload = build_compact_payload(
            html,
            url,
            source=source,
            comments=comments,
            mode="single",
        )
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        gz = gzip.compress(raw)
        logger.info(
            "Single compact: global_article_id=%s json=%.1f KB gzip=%.1f KB images=%d comments=%d",
            payload.get("global_article_id"),
            len(raw) / 1024,
            len(gz) / 1024,
            len((payload.get("article") or {}).get("images") or []),
            len(payload.get("comments_normalized") or []),
        )
        if args.dry_run:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        else:
            producer = create_kafka_producer(KAFKA_BROKER, KAFKA_TOPIC)
            _produce_with_retry(producer, KAFKA_TOPIC, payload)
            flush_producer(producer, timeout=120)
            logger.info(
                "Đã gửi single lên Kafka topic=%s key=%s",
                KAFKA_TOPIC,
                payload.get("global_article_id"),
            )
        seen.mark(payload)
    finally:
        if producer is not None:
            try:
                flush_producer(producer, timeout=60)
            except Exception:  # noqa: BLE001
                pass
        seen.close()
    return 0


async def run_rss(args: argparse.Namespace) -> int:
    sources = parse_sources(args.sources)
    feeds = all_rss_feeds(sources)
    logger.info(
        "=== MODE RSS === sources=%s feeds=%d interval=%ss topic=%s",
        ",".join(sources),
        len(feeds),
        args.interval,
        KAFKA_TOPIC,
    )
    seen = SeenStore(args.state_db)
    producer = create_kafka_producer(KAFKA_BROKER, KAFKA_TOPIC)
    total_sent = 0
    try:
        async with NewsScraper() as scraper:
            while True:
                started = time.monotonic()
                try:
                    sent, failed, feed_errors = await _rss_round(
                        scraper,
                        feeds,
                        seen,
                        producer,
                        KAFKA_TOPIC,
                        args.concurrency,
                    )
                    total_sent += sent
                    elapsed = time.monotonic() - started
                    logger.info(
                        "RSS round xong: gửi=%d lỗi=%d lỗi_feed=%d "
                        "tổng_đã_gửi=%d thời_gian=%.1fs",
                        sent,
                        failed,
                        feed_errors,
                        total_sent,
                        elapsed,
                    )
                except Exception as exc:  # noqa: BLE001 - loop không chết
                    logger.exception("Lỗi vòng RSS: %s", exc)

                if args.once:
                    break
                logger.info("Ngủ %ss rồi quét RSS tiếp...", args.interval)
                await asyncio.sleep(max(1, args.interval))
    finally:
        try:
            flush_producer(producer, timeout=60)
        except Exception:  # noqa: BLE001
            pass
        seen.close()
    return 0


# ---------------------------------------------------------------------------
# Mode 2: Backfill -> Parquet Snappy -> RustFS
# ---------------------------------------------------------------------------


async def run_backfill(args: argparse.Namespace) -> int:
    """Mode backfill (Packer): archive USB/Drive -> Parquet 1.000 bài/file -> ADLS/local.

    Khi bật ``--skip-seen``: bỏ qua các ``global_article_id`` đã có trong
    ``--state-db`` (seen_urls.db) và ghi nhận lại ngay sau khi upload từng batch
    thành công, nhờ vậy chạy lại nhiều đợt không bị đóng gói/upload trùng.
    """
    input_dir = getattr(args, "input", BACKFILL_INPUT_DIR) or BACKFILL_INPUT_DIR
    batch_size = max(1, int(getattr(args, "batch_size", BACKFILL_BATCH_SIZE_DEFAULT) or 1000))
    sources = set(parse_sources(args.sources))
    skip_seen = bool(getattr(args, "skip_seen", False))
    dry_run = bool(getattr(args, "dry_run", False))
    logger.info(
        "=== MODE BACKFILL (PACKER) === input=%s batch_size=%d limit=%d per_source_limit=%d "
        "skip_seen=%s state_db=%s storage_backend=%s cache=%s",
        input_dir,
        batch_size,
        int(getattr(args, "limit", 0) or 0),
        int(getattr(args, "per_source_limit", 0) or 0),
        skip_seen,
        args.state_db,
        getattr(args, "storage_backend", STORAGE_BACKEND),
        args.cache_dir,
    )
    storage = create_lake_storage(getattr(args, "storage_backend", None))
    prefix = backfill_prefix_for(storage)
    logger.info("Storage đích: %s | prefix=%s", storage.describe(), prefix)
    seen_store = SeenStore(args.state_db) if skip_seen else None
    uploaded = 0
    total_bytes = 0
    files_uploaded = 0
    upload_started = time.monotonic()

    from queue import Queue
    from threading import Thread

    upload_queue: Queue = Queue()
    upload_errors: list[BaseException] = []

    def upload_batch(batch: dict[str, Any]) -> None:
        nonlocal uploaded, total_bytes, files_uploaded
        if dry_run:
            uri = f"dry-run:{batch['key']}"
        else:
            uri = storage.upload_file(batch["local_path"], batch["key"])
            if seen_store is not None:
                seen_store.mark_many(batch.get("seen_records") or [])
            try:
                Path(batch["local_path"]).unlink()
            except OSError:
                pass
        batch["uri"] = uri
        uploaded += int(batch["count"])
        total_bytes += int(batch["bytes"])
        files_uploaded += 1
        elapsed = max(0.01, time.monotonic() - upload_started)
        logger.info(
            "Upload Packer batch #%d [%s]: %d bài | %.1f KB | tổng %.1f MB (%.2f MB/s) | %s",
            batch["batch_idx"],
            batch["source"],
            batch["count"],
            batch["bytes"] / 1024,
            total_bytes / 1024 / 1024,
            total_bytes / 1024 / 1024 / elapsed,
            uri,
        )

    def upload_worker() -> None:
        while True:
            batch = upload_queue.get()
            try:
                if batch is None:
                    return
                if upload_errors:
                    try:
                        Path(batch["local_path"]).unlink()
                    except OSError:
                        pass
                    continue
                try:
                    upload_batch(batch)
                except BaseException as exc:  # noqa: BLE001
                    upload_errors.append(exc)
                    logger.exception(
                        "Upload Packer batch #%d [%s] thất bại: %s",
                        batch.get("batch_idx"),
                        batch.get("source"),
                        exc,
                    )
            finally:
                upload_queue.task_done()

    def handle_batch(batch: dict[str, Any]) -> None:
        if upload_errors:
            try:
                Path(batch["local_path"]).unlink()
            except OSError:
                pass
            raise RuntimeError(
                f"Upload batch trước đó thất bại: {upload_errors[0]}"
            ) from upload_errors[0]
        upload_queue.put(batch)

    worker = Thread(target=upload_worker, name="packer-upload", daemon=True)
    worker.start()
    pack_exc: BaseException | None = None
    batches: list[dict[str, Any]] = []
    try:
        try:
            batches = pack_archive(
                input_dir,
                args.cache_dir,
                batch_size=batch_size,
                limit=int(getattr(args, "limit", 0) or 0),
                per_source_limit=int(getattr(args, "per_source_limit", 0) or 0),
                sources=sources,
                key_prefix=prefix,
                seen_store=seen_store,
                skip_seen=skip_seen,
                batch_sink=handle_batch,
            )
        except BaseException as exc:  # noqa: BLE001
            pack_exc = exc
    finally:
        upload_queue.put(None)
        upload_queue.join()
        worker.join(timeout=120)
        if seen_store is not None:
            seen_store.close()
    if pack_exc is not None:
        raise pack_exc
    if upload_errors:
        raise RuntimeError(
            f"Upload thất bại sau {files_uploaded} batch: {upload_errors[0]}"
        ) from upload_errors[0]
    if not batches:
        if skip_seen:
            logger.info(
                "Không còn bài mới cần đóng gói: toàn bộ đã có trong seen_urls.db (%s)",
                args.state_db,
            )
            return 0
        logger.error("Không tìm thấy bài hợp lệ trong archive %s", input_dir)
        return 1
    logger.info(
        "BACKFILL/PACKER hoàn tất: %d bài -> %d file Parquet | %.1f MB | %s",
        uploaded,
        files_uploaded,
        total_bytes / 1024 / 1024,
        storage.describe(),
    )
    return 0


# ---------------------------------------------------------------------------
# Mode 3: Replay -> Kafka burst
# ---------------------------------------------------------------------------


def _collect_replay_sources(
    storage: Any,
    cache_dir: Path,
    *,
    use_remote: bool,
    prefix: str,
) -> list[tuple[str, str]]:
    """Trả về danh sách ("local", path) hoặc ("remote", key) chứa Parquet backfill."""
    local_files = sorted(
        str(path) for path in cache_dir.rglob("*.parquet") if path.is_file()
    )
    if local_files:
        logger.info("Replay dùng %d file Parquet local trong %s", len(local_files), cache_dir)
        return [("local", path) for path in local_files]
    if use_remote:
        try:
            keys = [
                key
                for key in storage.list_keys(f"{prefix.strip('/')}/")
                if key.lower().endswith(".parquet")
            ]
            if keys:
                logger.info(
                    "Tìm thấy %d file Parquet trên %s", len(keys), storage.describe()
                )
                return [("remote", key) for key in keys]
        except Exception as exc:  # noqa: BLE001
            logger.warning("Không list được Parquet trên remote: %s", exc)
    return []


def _local_replay_path(
    kind: str, ref: str, storage: Any, cache_dir: Path
) -> Path:
    if kind == "local":
        return Path(ref)
    # Giữ nguyên cấu trúc tương đối dưới cache_dir/_replay_remote/
    safe = ref.lstrip("/").replace("/", "__")
    target = cache_dir / "_replay_remote" / safe
    if not target.exists():
        storage.download_file(ref, target)
    return target


async def run_replay(args: argparse.Namespace) -> int:
    count = max(1, args.count)
    rate = max(0.1, float(args.rate))
    cache_dir = Path(args.cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)

    logger.info(
        "=== MODE REPLAY === count=%d rate=%.1f bài/s topic=%s order=%s",
        count,
        rate,
        KAFKA_TOPIC,
        "random" if args.random else "sequential",
    )

    storage = create_lake_storage(getattr(args, "storage_backend", None))
    prefix = backfill_prefix_for(storage)
    file_refs = _collect_replay_sources(
        storage, cache_dir, use_remote=not args.local_only, prefix=prefix
    )
    if not file_refs:
        logger.error(
            "Không tìm thấy file Parquet nào trên %s (%s/) hoặc local (%s)",
            storage.describe(),
            prefix,
            cache_dir,
        )
        return 1

    if args.random:
        random.shuffle(file_refs)

    producer = create_kafka_producer(KAFKA_BROKER, KAFKA_TOPIC)
    sent = 0
    errors = 0
    started = time.monotonic()
    last_report = 0
    target_total = count

    def make_replay_payload(row: dict[str, Any]) -> dict[str, Any]:
        raw_payload = row.get("payload_json")
        if raw_payload:
            payload = json.loads(str(raw_payload))
        else:
            payload = compact_from_legacy_record(row)
        payload["ingest_mode"] = "replay"
        payload["crawled_at"] = now_vn_iso()
        if not payload.get("global_article_id"):
            aid = str(payload.get("source_article_id") or payload.get("article_id") or "")
            if not aid:
                aid = source_article_id_from_url(
                    str(payload.get("source") or ""), str(payload.get("url") or "")
                )
            payload["global_article_id"] = global_article_id(
                str(payload.get("source") or "unknown"), aid
            )
        return payload

    try:
        for kind, ref in file_refs:
            if sent >= count:
                break
            try:
                local_path = _local_replay_path(kind, ref, storage, cache_dir)
                df = pl.read_parquet(str(local_path))
            except Exception as exc:  # noqa: BLE001
                logger.warning("Không đọc được file %s: %s", ref, exc)
                continue

            rows_available = df.height
            need = count - sent
            if rows_available <= 0:
                continue

            if args.random:
                take = min(need, rows_available)
                indices = random.sample(range(rows_available), take)
            else:
                take = min(need, rows_available)
                indices = list(range(take))

            for row_idx in indices:
                try:
                    row = df.row(row_idx, named=True)
                    payload = make_replay_payload(row)
                except Exception as exc:  # noqa: BLE001
                    errors += 1
                    logger.warning("Lỗi đọc dòng %d của %s: %s", row_idx, ref, exc)
                    continue

                key = str(payload.get("global_article_id") or payload.get("article_id") or "")
                try:
                    produce_record(producer, KAFKA_TOPIC, payload, key=key, wait=False)
                    sent += 1
                except Exception as exc:  # noqa: BLE001
                    errors += 1
                    logger.warning(
                        "Gửi replay lỗi ở bài %d (%s): %s",
                        sent + 1,
                        key,
                        exc,
                    )
                    continue

                # Rate pacing: mốc thời gian lý tưởng cho bài thứ `sent`
                target_time = started + sent / rate
                delay = target_time - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)

                if sent % 500 == 0 or sent == count:
                    flush_producer(producer, timeout=120)
                    elapsed = max(time.monotonic() - started, 0.001)
                    actual_rate = sent / elapsed
                    logger.info(
                        "Replay tiến độ: %d/%d bài | %.1f bài/s thực tế | %.1fs",
                        sent,
                        target_total,
                        actual_rate,
                        elapsed,
                    )
                    last_report = sent

                if sent >= count:
                    break

        flush_producer(producer, timeout=180)
        elapsed = max(time.monotonic() - started, 0.001)
        if sent != last_report:
            logger.info(
                "Replay tiến độ: %d/%d bài | %.1f bài/s thực tế | %.1fs",
                sent,
                target_total,
                sent / elapsed,
                elapsed,
            )
        logger.info(
            "REPLAY hoàn tất: đã gửi=%d/%d, lỗi=%d, thời_gian=%.1fs, tốc_độ=%.1f bài/s",
            sent,
            target_total,
            errors,
            elapsed,
            sent / elapsed,
        )
    except KeyboardInterrupt:
        logger.warning("Replay bị dừng bởi người dùng, đang flush...")
        try:
            flush_producer(producer, timeout=60)
        except Exception:  # noqa: BLE001
            pass
    return 0 if sent > 0 or errors == 0 else 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lakehouse-crawler",
        description=(
            "Crawler Layer 1 cho Vietnam News Data Lakehouse: VnExpress, Tuổi Trẻ, Dân trí. "
            "Hỗ trợ 4 chế độ single / rss / backfill (Packer) / replay."
        ),
    )
    parser.add_argument(
        "--mode",
        choices=("single", "rss", "backfill", "replay"),
        default=os.getenv("CRAWLER_MODE", "rss"),
        help="Chế độ chạy (mặc định: rss)",
    )
    parser.add_argument(
        "--sources",
        default=os.getenv("SOURCES", ",".join(ALL_SOURCES)),
        help="Danh sách nguồn, phân tách bởi dấu phẩy",
    )

    rss = parser.add_argument_group("rss mode")
    rss.add_argument(
        "--interval",
        type=int,
        default=RSS_INTERVAL_DEFAULT,
        help="Chu kỳ quét RSS (giây), mặc định 900",
    )
    rss.add_argument(
        "--once",
        action="store_true",
        help="Chỉ quét RSS 1 vòng rồi thoát (tiện cho docker exec test)",
    )

    single = parser.add_argument_group("single mode")
    single.add_argument(
        "--url",
        default="",
        help="URL bài báo cần cào nóng (mode single), chạy hoàn toàn trên RAM",
    )
    single.add_argument(
        "--no-comments",
        action="store_true",
        help="Không gọi API bình luận ở mode single",
    )
    single.add_argument(
        "--max-comment-pages",
        type=int,
        default=100,
        help="Giới hạn trang bình luận ở mode single (mặc định 100)",
    )

    backfill = parser.add_argument_group("backfill mode (Packer)")
    backfill.add_argument(
        "--input",
        default=BACKFILL_INPUT_DIR,
        help=f"Folder archive USB/Drive đầu vào (mặc định: {BACKFILL_INPUT_DIR})",
    )
    backfill.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Giới hạn tổng số bài đóng gói sau khi lọc nguồn (0 = tất cả)",
    )
    backfill.add_argument(
        "--per-source-limit",
        type=int,
        default=0,
        help="Giới hạn số bài tối đa cho mỗi đầu báo để chia đều khi kho có nhiều nguồn (0 = không giới hạn)",
    )
    backfill.add_argument(
        "--skip-seen",
        action="store_true",
        help="Bỏ qua bài đã có trong --state-db (seen_urls.db) và ghi nhận sau khi upload thành công",
    )
    backfill.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Số bài mỗi file Parquet (mặc định 1000)",
    )
    backfill.add_argument(
        "--max-pages-per-category",
        type=int,
        default=MAX_PAGES_PER_CATEGORY,
        help="(legacy) Số trang tối đa mỗi category",
    )

    replay = parser.add_argument_group("replay mode")
    replay.add_argument(
        "--count",
        type=int,
        default=REPLAY_COUNT_DEFAULT,
        help="Số bài replay (mặc định 5000)",
    )
    replay.add_argument(
        "--rate",
        type=float,
        default=REPLAY_RATE_DEFAULT,
        help="Tốc độ replay bài/giây (mặc định 200)",
    )
    replay.add_argument(
        "--random",
        action="store_true",
        help="Chọn bài/thứ tự file ngẫu nhiên khi replay",
    )
    replay.add_argument(
        "--local-only",
        action="store_true",
        help="Replay chỉ đọc local cache, không list RustFS",
    )

    parser.add_argument(
        "--storage-backend",
        choices=("auto", "adls", "local"),
        default=STORAGE_BACKEND if STORAGE_BACKEND in {"auto", "adls", "local"} else "auto",
        help="Backend storage cho backfill/replay: auto|adls|local",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Không gửi Kafka/upload thật (single in JSON, backfill chỉ pack local)",
    )
    parser.add_argument(
        "--state-db",
        default=STATE_DB_PATH,
        help="Đường dẫn SQLite checkpoint",
    )
    parser.add_argument(
        "--cache-dir",
        default=BACKFILL_CACHE_DIR,
        help="Thư mục local mirror Parquet/fallback replay",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=FETCH_CONCURRENCY,
        help="Số bài tải chi tiết đồng thời tối đa",
    )
    parser.add_argument(
        "--log-level",
        default=os.getenv("LOG_LEVEL", "INFO"),
        help="DEBUG/INFO/WARNING/ERROR",
    )
    return parser


async def async_main(args: argparse.Namespace) -> int:
    if args.mode == "single":
        return await run_single(args)
    if args.mode == "rss":
        return await run_rss(args)
    if args.mode == "backfill":
        return await run_backfill(args)
    if args.mode == "replay":
        return await run_replay(args)
    return 2


def main(argv: list[str] | None = None) -> int:
    os.environ.setdefault("LOG_LEVEL", "INFO")
    parser = build_parser()
    args = parser.parse_args(argv)
    os.environ["LOG_LEVEL"] = args.log_level
    setup_logging()
    logger.info(
        "Khởi động Layer 1 crawler: mode=%s kafka=%s topic=%s storage=%s state_db=%s",
        args.mode,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        args.storage_backend,
        args.state_db,
    )
    try:
        return asyncio.run(async_main(args))
    except KeyboardInterrupt:
        logger.warning("Đã dừng bởi Ctrl+C")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
