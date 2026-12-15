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
        BACKFILL_LIMIT_DEFAULT,
        FETCH_CONCURRENCY,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        MAX_PAGES_PER_CATEGORY,
        REPLAY_COUNT_DEFAULT,
        REPLAY_RATE_DEFAULT,
        RSS_INTERVAL_DEFAULT,
        S3_BACKFILL_PREFIX,
        S3_BUCKET,
        S3_ENDPOINT,
        SCHEMA_FIELDS,
        SOURCE_CONFIGS,
        STATE_DB_PATH,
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
except ImportError:  # chạy trực tiếp `python main.py` trong container
    from config import (  # type: ignore[no-redef]
        ALL_SOURCES,
        BACKFILL_BATCH_SIZE_DEFAULT,
        BACKFILL_CACHE_DIR,
        BACKFILL_LIMIT_DEFAULT,
        FETCH_CONCURRENCY,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        MAX_PAGES_PER_CATEGORY,
        REPLAY_COUNT_DEFAULT,
        REPLAY_RATE_DEFAULT,
        RSS_INTERVAL_DEFAULT,
        S3_BACKFILL_PREFIX,
        S3_BUCKET,
        S3_ENDPOINT,
        SCHEMA_FIELDS,
        SOURCE_CONFIGS,
        STATE_DB_PATH,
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
    for noisy in ("httpx", "httpcore", "kafka", "botocore", "urllib3"):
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
            article_id = article_id_for(url)
            existing = candidates.get(article_id)
            if existing is None:
                candidates[article_id] = item
                continue
            # Nếu bài xuất hiện ở cả feed "Tin mới nhất" lẫn chuyên mục cụ thể,
            # ưu tiên category cụ thể hơn.
            old_cat = str(existing.get("category_raw", "")).casefold()
            new_cat = str(item.get("category_raw", "")).casefold()
            if old_cat in generic_categories and new_cat not in generic_categories:
                candidates[article_id] = item

    if not candidates:
        logger.info("RSS: không có bài mới trong vòng này")
        return 0, 0, feed_errors

    already = seen.seen_ids(candidates.keys())
    new_items = [
        item
        for article_id, item in candidates.items()
        if article_id not in already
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
        try:
            _produce_with_retry(producer, topic, record)
            seen.mark(record)
            sent += 1
        except Exception as exc:  # noqa: BLE001
            failed += 1
            logger.error("Không gửi được bài %s: %s", record.get("url"), exc)

    flush_producer(producer, timeout=120)
    return sent, failed, feed_errors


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
    sources = parse_sources(args.sources)
    batch_size = max(1, args.batch_size)
    limits = _per_source_limits(args.limit, sources)
    run_dt = now_vn()
    run_ts = run_dt.strftime("%Y%m%d_%H%M%S")
    cache_dir = Path(args.cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)

    logger.info(
        "=== MODE BACKFILL === sources=%s limit=%d batch_size=%d "
        "s3=%s/%s cache=%s",
        ",".join(sources),
        args.limit,
        batch_size,
        S3_ENDPOINT,
        S3_BUCKET,
        cache_dir,
    )

    seen = SeenStore(args.state_db)
    s3 = S3Storage()
    try:
        s3.ensure_bucket()
    except Exception as exc:  # noqa: BLE001
        logger.error("Không kết nối/khởi tạo được bucket S3: %s", exc)
        seen.close()
        return 1

    total_uploaded = 0
    total_failed = 0
    total_batches = 0

    try:
        async with NewsScraper() as scraper:
            for source in sources:
                target = limits.get(source, 0)
                if target <= 0:
                    continue
                cfg = get_source_config(source)
                already = seen.count(source=source, mode="backfill")
                discover_target = target + already
                logger.info(
                    "[%s] mục tiêu=%d, đã backfill trước đó=%d -> tìm %d URL",
                    source,
                    target,
                    already,
                    discover_target,
                )
                items = await scraper.discover_backfill(
                    cfg,
                    discover_target,
                    max_pages_per_category=args.max_pages_per_category,
                )
                seen_ids = seen.seen_ids(article_id_for(item["url"]) for item in items)
                unseen = [
                    item
                    for item in items
                    if article_id_for(item["url"]) not in seen_ids
                ][:target]
                logger.info(
                    "[%s] phát hiện %d URL, lấy %d bài chưa cào để tải chi tiết",
                    source,
                    len(items),
                    len(unseen),
                )
                if not unseen:
                    logger.info("[%s] không còn bài mới để backfill", source)
                    continue

                buffer: list[dict[str, Any]] = []
                batch_idx = 0
                source_uploaded = 0
                source_failed = 0
                source_started = time.monotonic()

                async def flush_buffer() -> None:
                    nonlocal buffer, batch_idx, total_uploaded
                    nonlocal total_batches, source_uploaded
                    if not buffer:
                        return
                    batch_idx += 1
                    info = upload_backfill_batch(
                        buffer,
                        source=source,
                        batch_idx=batch_idx,
                        run_ts=run_ts,
                        s3=s3,
                        cache_dir=cache_dir,
                    )
                    seen.mark_many(buffer, status="done")
                    total_uploaded += len(buffer)
                    total_batches += 1
                    source_uploaded += len(buffer)
                    logger.info(
                        "[%s] batch #%d: %d bài | %.1f KB | %s",
                        source,
                        batch_idx,
                        info["count"],
                        info["bytes"] / 1024,
                        info["s3_url"],
                    )
                    buffer = []

                for chunk in _chunks(unseen, batch_size):
                    async for record, error_item in scraper.fetch_articles(
                        chunk, concurrency=args.concurrency
                    ):
                        if error_item is not None:
                            source_failed += 1
                            total_failed += 1
                            if source_failed <= 10 or source_failed % 50 == 0:
                                logger.warning(
                                    "[%s] tải lỗi (%d): %s | %s",
                                    source,
                                    source_failed,
                                    error_item.get("url"),
                                    error_item.get("error"),
                                )
                            continue
                        assert record is not None
                        buffer.append(record)
                        if len(buffer) >= batch_size:
                            await flush_buffer()

                await flush_buffer()
                elapsed = time.monotonic() - source_started
                rate = source_uploaded / elapsed if elapsed > 0 else 0.0
                logger.info(
                    "[%s] xong: upload=%d lỗi=%d batches=%d thời_gian=%.1fs (%.1f bài/s)",
                    source,
                    source_uploaded,
                    source_failed,
                    batch_idx,
                    elapsed,
                    rate,
                )
    finally:
        seen.close()

    logger.info(
        "BACKFILL hoàn tất: tổng bài upload=%d, batch=%d, lỗi=%d",
        total_uploaded,
        total_batches,
        total_failed,
    )
    return 0 if total_uploaded > 0 or total_failed == 0 else 1


# ---------------------------------------------------------------------------
# Mode 3: Replay -> Kafka burst
# ---------------------------------------------------------------------------


def _collect_replay_sources(
    s3: S3Storage, cache_dir: Path, use_s3: bool
) -> list[tuple[str, str]]:
    """Trả về danh sách ("s3", key) hoặc ("local", path) chứa Parquet backfill."""
    files: list[tuple[str, str]] = []
    if use_s3:
        try:
            keys = [
                key
                for key in s3.list_keys(f"{S3_BACKFILL_PREFIX}/")
                if key.lower().endswith(".parquet")
            ]
            if keys:
                logger.info("Tìm thấy %d file Parquet trên RustFS", len(keys))
                files = [("s3", key) for key in keys]
        except Exception as exc:  # noqa: BLE001
            logger.warning("Không list được Parquet trên RustFS: %s", exc)

    if not files:
        local_files = sorted(
            str(path) for path in cache_dir.rglob("*.parquet") if path.is_file()
        )
        logger.info(
            "Fallback local: %d file Parquet trong %s", len(local_files), cache_dir
        )
        files = [("local", path) for path in local_files]
    return files


def _local_replay_path(
    kind: str, ref: str, s3: S3Storage, cache_dir: Path
) -> Path:
    if kind == "local":
        return Path(ref)
    # Giữ nguyên cấu trúc tương đối dưới cache_dir/_replay_s3/
    safe = ref.lstrip("/").replace("/", "__")
    target = cache_dir / "_replay_s3" / safe
    if not target.exists():
        s3.download_file(ref, target)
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

    s3 = S3Storage()
    file_refs = _collect_replay_sources(s3, cache_dir, use_s3=not args.local_only)
    if not file_refs:
        logger.error(
            "Không tìm thấy file Parquet nào trên RustFS (%s/%s/) hoặc local (%s)",
            S3_ENDPOINT,
            S3_BUCKET,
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

    try:
        for kind, ref in file_refs:
            if sent >= count:
                break
            try:
                local_path = _local_replay_path(kind, ref, s3, cache_dir)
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
                except Exception as exc:  # noqa: BLE001
                    errors += 1
                    logger.warning("Lỗi đọc dòng %d của %s: %s", row_idx, ref, exc)
                    continue

                payload: dict[str, str] = {}
                for field in SCHEMA_FIELDS:
                    value = row.get(field)
                    payload[field] = "" if value is None else str(value)
                payload["ingest_mode"] = "replay"
                payload["crawled_at"] = now_vn_iso()
                if not payload["article_id"]:
                    payload["article_id"] = article_id_for(payload["url"])

                try:
                    produce_record(
                        producer,
                        KAFKA_TOPIC,
                        payload,
                        key=payload["article_id"],
                        wait=False,
                    )
                    sent += 1
                except Exception as exc:  # noqa: BLE001
                    errors += 1
                    logger.warning(
                        "Gửi replay lỗi ở bài %d (%s): %s",
                        sent + 1,
                        payload["article_id"],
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
            "Crawler cho Vietnam News Data Lakehouse: VnExpress, Tuổi Trẻ, Dân trí. "
            "Hỗ trợ 3 chế độ rss / backfill / replay."
        ),
    )
    parser.add_argument(
        "--mode",
        choices=("rss", "backfill", "replay"),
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

    backfill = parser.add_argument_group("backfill mode")
    backfill.add_argument(
        "--limit",
        type=int,
        default=BACKFILL_LIMIT_DEFAULT,
        help="Tổng số bài cần backfill (chia đều cho các nguồn)",
    )
    backfill.add_argument(
        "--batch-size",
        type=int,
        default=BACKFILL_BATCH_SIZE_DEFAULT,
        help="Số bài mỗi file Parquet (mặc định 1000)",
    )
    backfill.add_argument(
        "--max-pages-per-category",
        type=int,
        default=MAX_PAGES_PER_CATEGORY,
        help="Số trang tối đa mỗi category khi fallback phân trang",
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
        "Khởi động crawler: mode=%s kafka=%s topic=%s s3=%s/%s state_db=%s",
        args.mode,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        S3_ENDPOINT,
        S3_BUCKET,
        args.state_db,
    )
    try:
        return asyncio.run(async_main(args))
    except KeyboardInterrupt:
        logger.warning("Đã dừng bởi Ctrl+C")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
