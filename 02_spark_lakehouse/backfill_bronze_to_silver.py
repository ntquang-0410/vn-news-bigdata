#!/usr/bin/env python3
"""Job backfill: Bronze Parquet (ADLS Gen2 hoặc local) -> 4 bảng Silver + 3 bảng Gold Delta
+ đồng bộ Vector Serving (LanceDB mặc định trên az://<container>/lancedb, hoặc Qdrant).

Cờ ``--gold-only``: chỉ rebuild 3 bảng Gold từ ``silver/articles`` hiện có, không đọc
lại Bronze và không khởi tạo embedding model (tiết kiệm RAM khi chạy đợt lớn).

Ví dụ trong container Spark:
    docker exec -it lakehouse_spark spark-submit \\
      --driver-memory 1536m \\
      --packages io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.hadoop:hadoop-azure:3.4.1 \\
      --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \\
      --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \\
      /opt/spark/work-dir/backfill_bronze_to_silver.py

Chạy local trên thư mục tạm (không cần Azure):
    python backfill_bronze_to_silver.py --local-path /tmp/lakehouse_test --limit 10
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path

try:
    from . import lancedb_sync, qdrant_sync, spark_session, transforms
except ImportError:  # pragma: no cover - spark-submit chạy script trực tiếp
    import lancedb_sync  # type: ignore[no-redef]
    import qdrant_sync  # type: ignore[no-redef]
    import spark_session  # type: ignore[no-redef]
    import transforms  # type: ignore[no-redef]

logger = logging.getLogger("lakehouse.backfill")


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    for noisy in ("py4j", "org.apache", "delta", "urllib3", "httpx", "httpx2", "huggingface_hub"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Bronze Parquet -> Silver/Gold Delta Lakehouse"
    )
    parser.add_argument(
        "--local-path",
        default=None,
        help="Gốc lakehouse local (chứa bronze/backfill, silver/, gold/) để test không cần Azure",
    )
    parser.add_argument(
        "--base-uri",
        default=None,
        help="Ghi đè gốc lakehouse, mặc định abfss://<container>@<account>.dfs.core.windows.net",
    )
    parser.add_argument(
        "--bronze-path",
        default=None,
        help="Ghi đè đường dẫn Parquet Bronze (mặc định <base>/bronze/backfill)",
    )
    parser.add_argument(
        "--path-glob",
        default="*.parquet",
        help="Glob lọc tên file Parquet trong bronze path (vd batch_20261221_220628_*.parquet)",
    )
    parser.add_argument(
        "--source",
        default=None,
        help="Chỉ đọc 1 nguồn, ví dụ tuoitre (thư mục source=tuoitre)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Giới hạn số Parquet record đọc vào (0 = tất cả; dùng khi test)",
    )
    parser.add_argument(
        "--skip-gold",
        action="store_true",
        help="Không tính lại 3 bảng Gold sau khi ghi Silver",
    )
    parser.add_argument(
        "--gold-only",
        action="store_true",
        help="Chỉ rebuild 3 bảng Gold từ silver/articles hiện có (không đọc Bronze, không sync vector)",
    )
    parser.add_argument(
        "--sync-vector",
        action="store_true",
        help="Sync vector theo VECTOR_BACKEND (mặc định lancedb, hoặc qdrant)",
    )
    parser.add_argument(
        "--sync-lancedb",
        action="store_true",
        help="Full-text chunk + embed & upsert lên LanceDB az://<container>/lancedb",
    )
    parser.add_argument(
        "--sync-qdrant",
        action="store_true",
        help="Tương thích ngược: nhúng & upsert lên Qdrant Cloud",
    )
    parser.add_argument(
        "--qdrant-limit",
        type=int,
        default=0,
        help="Giới hạn số bài upsert Qdrant (0 = tất cả)",
    )
    parser.add_argument(
        "--vector-limit",
        type=int,
        default=0,
        help="Giới hạn số bài upsert vector backend (0 = tất cả)",
    )
    return parser


def resolve_vector_backends(args) -> list[str]:
    env_backend = (os.getenv("VECTOR_BACKEND", "lancedb").strip().lower() or "lancedb")
    if env_backend not in {"lancedb", "qdrant"}:
        env_backend = "lancedb"
    backends: list[str] = []
    if args.sync_lancedb:
        backends.append("lancedb")
    if args.sync_qdrant:
        backends.append("qdrant")
    if args.sync_vector and not backends:
        backends.append(env_backend)
    return list(dict.fromkeys(backends))


def sync_lancedb_from_silver(spark, base_path: str, *, limit: int = 0) -> int:
    """Đọc Silver Delta (gồm cột text) -> chunk + embed + merge_insert LanceDB."""
    silver_path = f"{base_path.rstrip('/')}/silver/articles"
    silver_articles = spark.read.format("delta").load(silver_path)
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
    selected = silver_articles.select(*columns)
    if limit and int(limit) > 0:
        selected = selected.limit(int(limit))
    rows = (row.asDict(recursive=False) for row in selected.toLocalIterator())
    try:
        return lancedb_sync.upsert_articles_to_lancedb(
            rows,
            table_name=os.getenv("LANCEDB_TABLE") or lancedb_sync.DEFAULT_TABLE_NAME,
        )
    finally:
        lancedb_sync.release_embedding_model()


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)

    local_mode = bool(args.local_path)
    if args.local_path:
        base_path = str(Path(args.local_path).expanduser().resolve())
    else:
        base_path = (args.base_uri or spark_session.default_base_uri()).rstrip("/")

    bronze_path = args.bronze_path or (
        f"{base_path}/bronze/backfill"
        if not args.local_path
        else spark_session.join_uri(base_path, "bronze", "backfill")
    )
    if args.source:
        bronze_path = f"{bronze_path.rstrip('/')}/source={args.source}"

    logger.info("Backfill base=%s bronze=%s local_mode=%s", base_path, bronze_path, local_mode)
    spark = spark_session.build_spark_session(
        "vn-news-backfill-bronze-to-silver", local_mode=local_mode
    )
    try:
        if args.gold_only:
            logger.info(
                "Chế độ --gold-only: rebuild Gold từ Silver hiện có tại %s "
                "(không đọc Bronze, không sync vector)",
                base_path,
            )
            gold_counts = transforms.rebuild_gold_tables(spark, base_path)
            logger.info(
                "Đã rebuild Gold: %s", json.dumps(gold_counts, ensure_ascii=False)
            )
            logger.info("BACKFILL (gold-only) hoàn tất: base=%s", base_path)
            return 0

        try:
            # recursiveFileLookup tránh suy luận partition 'source' bị trùng với cột trong Parquet
            bronze_df = (
                spark.read.option("recursiveFileLookup", "true")
                .option("pathGlobFilter", args.path_glob or "*.parquet")
                .parquet(bronze_path)
            )
        except Exception as exc:  # noqa: BLE001
            logger.error("Không đọc được Parquet Bronze tại %s: %s", bronze_path, exc)
            return 1

        if "payload_json" not in bronze_df.columns:
            logger.error(
                "Parquet Bronze thiếu cột payload_json. Các cột hiện có: %s",
                bronze_df.columns,
            )
            return 1

        if args.limit and args.limit > 0:
            bronze_df = bronze_df.limit(int(args.limit))
        bronze_df = bronze_df.select("payload_json")

        tables = transforms.extract_silver_tables(
            spark, bronze_df, payload_col="payload_json"
        )
        # persist nhẹ 4 DataFrame để vừa đếm vừa ghi không phải parse JSON nhiều lần
        for key in ("articles", "article_images", "article_tags", "article_comments"):
            tables[key] = tables[key].persist()
        silver_counts = {key: tables[key].count() for key in tables}
        logger.info("Silver tách được: %s", json.dumps(silver_counts, ensure_ascii=False))

        if silver_counts["articles"] == 0:
            logger.warning("Không có bài hợp lệ để ghi Silver")
            return 0

        paths = transforms.upsert_silver_tables(spark, tables, base_path)
        logger.info("Đã upsert Silver: %s", json.dumps(paths, ensure_ascii=False))

        for key in ("articles", "article_images", "article_tags", "article_comments"):
            tables[key].unpersist()

        if not args.skip_gold:
            gold_counts = transforms.rebuild_gold_tables(spark, base_path)
            logger.info("Đã rebuild Gold: %s", json.dumps(gold_counts, ensure_ascii=False))

        vector_backends = resolve_vector_backends(args)
        vector_limit = args.vector_limit or args.qdrant_limit
        logger.info(
            "Vector backend cần sync=%s (VECTOR_BACKEND=%s)",
            vector_backends,
            os.getenv("VECTOR_BACKEND", "lancedb"),
        )

        # Sync vector sau Gold để model embedding không chiếm RAM của driver khi MLlib chạy
        for backend in vector_backends:
            if backend == "qdrant":
                if qdrant_sync.qdrant_configured():
                    try:
                        silver_articles = spark.read.format("delta").load(
                            f"{base_path.rstrip('/')}/silver/articles"
                        )
                        synced = qdrant_sync.sync_articles_df(
                            silver_articles, limit=vector_limit
                        )
                        logger.info("Đã upsert %d bài lên Qdrant Cloud", synced)
                    finally:
                        qdrant_sync.release_embedding_model()
                else:
                    logger.warning(
                        "Bỏ qua --sync-qdrant: thiếu QDRANT_URL/QDRANT_API_KEY"
                    )
            elif backend == "lancedb":
                try:
                    synced = sync_lancedb_from_silver(
                        spark, base_path, limit=vector_limit
                    )
                    logger.info(
                        "Đã chunk + upsert %d chunk bài báo lên LanceDB (%s)",
                        synced,
                        os.getenv("LANCEDB_URI")
                        or lancedb_sync.get_lancedb_config()["uri"],
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.exception("Lỗi sync LanceDB: %s", exc)
                    return 1

        logger.info("BACKFILL hoàn tất: base=%s", base_path)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
