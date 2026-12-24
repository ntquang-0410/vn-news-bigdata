#!/usr/bin/env python3
"""Unified Spark Structured Streaming job: Kafka -> Bronze -> Silver -> Vector (LanceDB) -> Gold.

Mỗi micro-batch (``foreachBatch``) thực hiện:
1. Ghi nguyên gói JSON vào ``bronze/live_raw`` (Delta).
2. Tách & upsert 4 bảng Silver Delta (articles, article_images, article_tags, article_comments).
3. Chunk + embed (E5) & upsert bài mới trong batch lên LanceDB trên Azure
   (``az://<container>/lancedb``, mặc định) hoặc Qdrant Cloud (``VECTOR_BACKEND=qdrant``).
4. Cập nhật 3 bảng Gold Delta định kỳ (mỗi 5 batch hoặc ``GOLD_EVERY_BATCH=true``).

Biến môi trường:
- ``VECTOR_BACKEND``: ``lancedb`` (mặc định) hoặc ``qdrant``.
- ``KAFKA_STARTING_OFFSETS``: ``latest`` (mặc định) hoặc ``earliest`` khi test.
- ``GOLD_EVERY_BATCH``: ``true`` để cập nhật Gold mọi batch.
- ``GOLD_REFRESH_EVERY_BATCHES``: chu kỳ batch cập nhật Gold (mặc định 5).
- ``KAFKA_MAX_OFFSETS_PER_TRIGGER``: giới hạn số message mỗi micro-batch (mặc định 500).
- ``STREAM_TRIGGER_INTERVAL``: processingTime, mặc định ``10 seconds``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

try:
    from . import lancedb_sync, qdrant_sync, spark_session, transforms
except ImportError:  # pragma: no cover - spark-submit chạy script trực tiếp
    import lancedb_sync  # type: ignore[no-redef]
    import qdrant_sync  # type: ignore[no-redef]
    import spark_session  # type: ignore[no-redef]
    import transforms  # type: ignore[no-redef]

logger = logging.getLogger("lakehouse.streaming")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    for noisy in ("py4j", "org.apache", "delta", "kafka", "httpx", "httpx2", "huggingface_hub"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Kafka -> Bronze/Silver/Gold Delta + LanceDB (hoặc Qdrant) Vector Serving"
    )
    parser.add_argument(
        "--local-path",
        default=None,
        help="Gốc lakehouse local (test không cần Azure)",
    )
    parser.add_argument(
        "--starting-offsets",
        default=os.getenv("KAFKA_STARTING_OFFSETS", "latest"),
        help="latest (mặc định) | earliest | JSON offsets",
    )
    parser.add_argument(
        "--checkpoint-location",
        default=os.getenv("SPARK_CHECKPOINT_LOCATION", ""),
        help="Thư mục checkpoint streaming (mặc định <base>/checkpoints/vn_news_stream_etl)",
    )
    parser.add_argument(
        "--sync-vector",
        action="store_true",
        help="Bật sync vector theo VECTOR_BACKEND (mặc định lancedb)",
    )
    parser.add_argument(
        "--sync-lancedb",
        action="store_true",
        help="Sync chunk + embedding lên LanceDB az://<container>/lancedb",
    )
    parser.add_argument(
        "--sync-qdrant",
        action="store_true",
        help="Tương thích ngược: sync lên Qdrant Cloud",
    )
    parser.add_argument(
        "--no-vector",
        action="store_true",
        help="Tắt toàn bộ bước sync vector",
    )
    parser.add_argument(
        "--no-lancedb",
        action="store_true",
        help="Tắt sync LanceDB",
    )
    parser.add_argument(
        "--no-qdrant",
        action="store_true",
        help="Tương thích ngược: tắt sync Qdrant",
    )
    parser.add_argument(
        "--gold-every-batch",
        action="store_true",
        default=_env_bool("GOLD_EVERY_BATCH", False),
        help="Cập nhật Gold mọi micro-batch (hoặc đặt GOLD_EVERY_BATCH=true)",
    )
    parser.add_argument(
        "--gold-refresh-every",
        type=int,
        default=int(os.getenv("GOLD_REFRESH_EVERY_BATCHES", "5")),
        help="Chu kỳ batch cập nhật Gold (mặc định 5)",
    )
    parser.add_argument(
        "--skip-gold",
        action="store_true",
        help="Không tính Gold trong job streaming (chạy bước Gold riêng để đỡ tốn RAM)",
    )
    parser.add_argument(
        "--available-now",
        action="store_true",
        help="Chạy tới khi xử lý hết dữ liệu hiện có rồi dừng (test)",
    )
    return parser


def resolve_stream_backends(args) -> list[str]:
    """Xác định backend vector cần sync cho streaming job."""
    if args.no_vector:
        return []
    env_backend = (
        os.getenv("VECTOR_BACKEND", "lancedb").strip().lower() or "lancedb"
    )
    if env_backend not in {"lancedb", "qdrant"}:
        env_backend = "lancedb"
    backends: list[str] = []
    if args.sync_lancedb:
        backends.append("lancedb")
    if args.sync_qdrant:
        backends.append("qdrant")
    if args.sync_vector and not backends:
        backends.append(env_backend)
    if not backends:
        backends.append(env_backend)
    if args.no_qdrant:
        backends = [b for b in backends if b != "qdrant"]
    if args.no_lancedb:
        backends = [b for b in backends if b != "lancedb"]
    return list(dict.fromkeys(backends))


def make_batch_processor(
    spark,
    base_path: str,
    *,
    vector_backends: list[str] | None = None,
    use_qdrant: bool | None = None,
    gold_every_batch: bool,
    gold_refresh_every: int,
    skip_gold: bool = False,
):
    """Tạo hàm ``foreachBatch`` cho streaming ETL.

    ``vector_backends`` mới (lancedb/qdrant); ``use_qdrant`` giữ tương thích nếu
    caller cũ chỉ truyền cờ boolean.
    """
    from pyspark.sql import functions as F

    bronze_live_raw_path = f"{base_path.rstrip('/')}/bronze/live_raw"
    if vector_backends is None:
        vector_backends = ["qdrant"] if use_qdrant else []

    def process_batch(batch_df, batch_id: int) -> None:
        started = time.time()
        batch_df = batch_df.persist()
        try:
            row_count = batch_df.count()
            if row_count == 0:
                logger.info("Batch %d: không có message mới", batch_id)
                return

            # 1) Bronze live_raw Delta
            bronze_rows = batch_df.select(
                "global_article_id", "raw_payload", "ingest_mode", "crawled_at"
            )
            # Chạy lại một đợt không được ghi trùng tin đã có trong Bronze
            if transforms._delta_exists(spark, bronze_live_raw_path):
                keys = ["global_article_id", "crawled_at"]
                existing = (
                    spark.read.format("delta")
                    .load(bronze_live_raw_path)
                    .select(*keys)
                    .distinct()
                )
                bronze_rows = bronze_rows.join(existing, on=keys, how="left_anti").select(
                    "global_article_id", "raw_payload", "ingest_mode", "crawled_at"
                )
            bronze_rows.write.format("delta").mode("append").save(bronze_live_raw_path)

            # 2) Silver Delta (4 bảng, upsert idempotent)
            tables = transforms.extract_silver_tables(
                spark, batch_df, payload_col="raw_payload"
            )
            transforms.upsert_silver_tables(spark, tables, base_path)

            # 3) Vector Serving: LanceDB (chunk full-text) hoặc Qdrant Cloud
            for backend in vector_backends:
                if backend == "qdrant":
                    if qdrant_sync.qdrant_configured():
                        try:
                            synced = qdrant_sync.sync_articles_df(tables["articles"])
                            logger.info(
                                "Batch %d: đã upsert %d bài lên Qdrant",
                                batch_id,
                                synced,
                            )
                        except Exception as exc:  # noqa: BLE001
                            logger.exception(
                                "Batch %d: lỗi Qdrant (bỏ qua): %s", batch_id, exc
                            )
                        finally:
                            qdrant_sync.release_embedding_model()
                    else:
                        logger.warning(
                            "Batch %d: bỏ qua Qdrant vì thiếu QDRANT_URL/QDRANT_API_KEY",
                            batch_id,
                        )
                elif backend == "lancedb":
                    try:
                        columns = [
                            "global_article_id",
                            "title",
                            "sapo",
                            "text",
                            "source",
                            "category_name",
                            "published_date",
                            "canonical_url",
                            "thumbnail_url",
                            "comment_total",
                        ]
                        # comment_total lấy từ Silver: tin RSS không kèm bình luận nên
                        # số trong batch bằng 0, còn Silver đã giữ số đúng.
                        silver_totals = (
                            spark.read.format("delta")
                            .load(f"{base_path.rstrip('/')}/silver/articles")
                            .select("global_article_id", "comment_total")
                        )
                        batch_ids = [
                            row[0]
                            for row in tables["articles"]
                            .select("global_article_id")
                            .distinct()
                            .collect()
                        ]
                        if len(batch_ids) <= transforms.MAX_IDS_FOR_FILE_SKIPPING:
                            # Để Delta bỏ qua tệp không chứa bài trong batch
                            silver_totals = silver_totals.filter(
                                F.col("global_article_id").isin(batch_ids)
                            )
                        article_rows = (
                            row.asDict(recursive=False)
                            for row in tables["articles"]
                            .drop("comment_total")
                            .join(silver_totals, on="global_article_id", how="left")
                            .select(*columns)
                            .toLocalIterator()
                        )
                        synced = lancedb_sync.upsert_articles_to_lancedb(
                            article_rows,
                            table_name=os.getenv("LANCEDB_TABLE")
                            or lancedb_sync.DEFAULT_TABLE_NAME,
                        )
                        logger.info(
                            "Batch %d: đã chunk + upsert %d chunk lên LanceDB",
                            batch_id,
                            synced,
                        )
                    except Exception as exc:  # noqa: BLE001
                        logger.exception(
                            "Batch %d: lỗi LanceDB (bỏ qua ELT): %s", batch_id, exc
                        )
                    finally:
                        lancedb_sync.release_embedding_model()

            # 4) Gold Delta định kỳ
            if not skip_gold and (
                gold_every_batch or batch_id % max(1, int(gold_refresh_every)) == 0
            ):
                # Giải phóng model embedding (nếu vừa dùng) để tránh OOM khi MLlib TF-IDF chạy
                qdrant_sync.release_embedding_model()
                lancedb_sync.release_embedding_model()
                gold_counts = transforms.rebuild_gold_tables(spark, base_path)
                logger.info(
                    "Batch %d: rebuild Gold xong %s",
                    batch_id,
                    json.dumps(gold_counts, ensure_ascii=False),
                )

            logger.info(
                "Batch %d: %d message -> Bronze/Silver xong trong %.1fs",
                batch_id,
                row_count,
                time.time() - started,
            )
        finally:
            batch_df.unpersist()

    return process_batch


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)

    local_mode = bool(args.local_path)
    if args.local_path:
        base_path = str(Path(args.local_path).expanduser().resolve())
    else:
        base_path = spark_session.default_base_uri().rstrip("/")

    checkpoint = args.checkpoint_location or (
        f"{base_path}/checkpoints/vn_news_stream_etl"
    )

    kafka_broker = os.getenv("KAFKA_BROKER", "kafka:9092")
    kafka_topic = os.getenv("KAFKA_TOPIC", "vn_news_raw")
    max_offsets = os.getenv("KAFKA_MAX_OFFSETS_PER_TRIGGER", "500").strip()
    trigger_interval = os.getenv("STREAM_TRIGGER_INTERVAL", "10 seconds").strip()

    logger.info(
        "Streaming ETL base=%s broker=%s topic=%s offsets=%s checkpoint=%s",
        base_path,
        kafka_broker,
        kafka_topic,
        args.starting_offsets,
        checkpoint,
    )
    spark = spark_session.build_spark_session(
        "vn-news-streaming-etl", local_mode=local_mode
    )
    try:
        kafka_stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka_broker)
            .option("subscribe", kafka_topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", max_offsets)
            .load()
        )
        meta_schema = "global_article_id STRING, ingest_mode STRING, crawled_at STRING"
        ts_udf = transforms.normalize_timestamp_vn_udf()
        from pyspark.sql import functions as F

        bronze_stream = (
            kafka_stream.select(
                F.col("key").cast("string").alias("kafka_key"),
                F.col("value").cast("string").alias("raw_payload"),
            )
            .withColumn("_meta", F.from_json("raw_payload", meta_schema))
            .select(
                F.coalesce(
                    F.nullif(F.trim(F.col("_meta.global_article_id")), F.lit("")),
                    F.col("kafka_key"),
                ).alias("global_article_id"),
                F.col("raw_payload").alias("raw_payload"),
                F.coalesce(
                    F.nullif(F.trim(F.col("_meta.ingest_mode")), F.lit("")),
                    F.lit("unknown"),
                ).alias("ingest_mode"),
                F.coalesce(
                    ts_udf(F.col("_meta.crawled_at")),
                    F.col("_meta.crawled_at"),
                    F.lit(""),
                ).alias("crawled_at"),
            )
        )

        vector_backends = resolve_stream_backends(args)
        logger.info("Streaming vector backends: %s", vector_backends)
        process_batch = make_batch_processor(
            spark,
            base_path,
            vector_backends=vector_backends,
            gold_every_batch=bool(args.gold_every_batch),
            gold_refresh_every=args.gold_refresh_every,
            skip_gold=bool(args.skip_gold),
        )

        writer = (
            bronze_stream.writeStream.foreachBatch(process_batch)
            .queryName("vn_news_lakehouse_etl")
            .option("checkpointLocation", checkpoint)
        )
        if args.available_now:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=trigger_interval)

        query = writer.start()
        query.awaitTermination()
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
