"""Lưu trữ cho crawler Lakehouse.

Bao gồm:
- ``SeenStore``: SQLite checkpoint/khử trùng lặp theo ``article_id``.
- ``S3Storage``: upload/download Parquet với RustFS (S3-compatible) qua boto3.
- ``create_kafka_producer`` / ``produce_record``: Kafka producer nén gzip,
  max_request_size 5MB, tự chờ Kafka sẵn sàng và tự tạo topic nếu cần.
- Ghi Parquet Snappy đúng schema chuẩn (9 cột string).
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Iterable, Sequence

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import (
    KafkaError,
    NoBrokersAvailable,
    TopicAlreadyExistsError,
)

try:  # import khi chạy như package
    from .config import (
        BACKFILL_CACHE_DIR,
        KAFKA_ACKS,
        KAFKA_BROKER,
        KAFKA_MAX_REQUEST_SIZE,
        KAFKA_PARTITIONS,
        KAFKA_TOPIC,
        KAFKA_WAIT_SECONDS,
        S3_ACCESS_KEY,
        S3_BACKFILL_PREFIX,
        S3_BUCKET,
        S3_ENDPOINT,
        S3_REGION,
        S3_SECRET_KEY,
        SCHEMA_FIELDS,
        STATE_DB_PATH,
        now_vn_iso,
    )
except ImportError:  # import khi chạy trực tiếp main.py trong container
    from config import (  # type: ignore[no-redef]
        BACKFILL_CACHE_DIR,
        KAFKA_ACKS,
        KAFKA_BROKER,
        KAFKA_MAX_REQUEST_SIZE,
        KAFKA_PARTITIONS,
        KAFKA_TOPIC,
        KAFKA_WAIT_SECONDS,
        S3_ACCESS_KEY,
        S3_BACKFILL_PREFIX,
        S3_BUCKET,
        S3_ENDPOINT,
        S3_REGION,
        S3_SECRET_KEY,
        SCHEMA_FIELDS,
        STATE_DB_PATH,
        now_vn_iso,
    )

logger = logging.getLogger("crawler.storage")

# ---------------------------------------------------------------------------
# Schema Parquet
# ---------------------------------------------------------------------------

PARQUET_SCHEMA = pa.schema([(name, pa.string()) for name in SCHEMA_FIELDS])


# ---------------------------------------------------------------------------
# SQLite checkpoint
# ---------------------------------------------------------------------------


class SeenStore:
    """Lưu các article_id đã xử lý để chống cào/gửi trùng."""

    def __init__(self, db_path: str | Path = STATE_DB_PATH) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            str(self.db_path), timeout=30.0, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS seen_urls (
                    article_id TEXT PRIMARY KEY,
                    url TEXT NOT NULL,
                    source TEXT,
                    ingest_mode TEXT,
                    title TEXT,
                    status TEXT DEFAULT 'done',
                    first_seen_at TEXT,
                    updated_at TEXT
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_seen_source ON seen_urls(source)"
            )
            self._conn.commit()

    def exists(self, article_id: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM seen_urls WHERE article_id = ? LIMIT 1",
                (article_id,),
            ).fetchone()
        return row is not None

    def seen_ids(self, article_ids: Iterable[str]) -> set[str]:
        ids = list(article_ids)
        if not ids:
            return set()
        found: set[str] = set()
        with self._lock:
            # SQLite giới hạn số tham số trong một câu lệnh (~999)
            for start in range(0, len(ids), 500):
                chunk = ids[start : start + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = self._conn.execute(
                    f"SELECT article_id FROM seen_urls WHERE article_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                found.update(row["article_id"] for row in rows)
        return found

    def all_ids(self) -> set[str]:
        """Lấy toàn bộ article_id đã ghi nhận (dùng skip-seen khi Packer chạy lại)."""
        with self._lock:
            rows = self._conn.execute("SELECT article_id FROM seen_urls").fetchall()
        return {str(row["article_id"]) for row in rows if row["article_id"]}

    def mark(self, record: dict[str, Any], status: str = "done") -> None:
        self.mark_many([record], status=status)

    def mark_many(
        self, records: Sequence[dict[str, Any]], status: str = "done"
    ) -> int:
        if not records:
            return 0
        timestamp = now_vn_iso()
        rows = []
        for record in records:
            article_id = str(
                record.get("global_article_id")
                or record.get("article_id")
                or record.get("source_article_id")
                or ""
            )
            if not article_id:
                continue
            article_obj = record.get("article")
            title = str(
                record.get("title")
                or (article_obj.get("title") if isinstance(article_obj, dict) else "")
                or ""
            )[:1000]
            rows.append(
                (
                    article_id,
                    str(record.get("url", "")),
                    str(record.get("source", "")),
                    str(record.get("ingest_mode", "")),
                    title,
                    status,
                    timestamp,
                    timestamp,
                )
            )
        if not rows:
            return 0
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO seen_urls (
                    article_id, url, source, ingest_mode, title,
                    status, first_seen_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(article_id) DO UPDATE SET
                    url = excluded.url,
                    source = excluded.source,
                    ingest_mode = excluded.ingest_mode,
                    title = excluded.title,
                    status = excluded.status,
                    updated_at = excluded.updated_at
                """,
                rows,
            )
            self._conn.commit()
        return len(rows)

    def count(
        self, source: str | None = None, mode: str | None = None
    ) -> int:
        query = "SELECT COUNT(*) AS c FROM seen_urls WHERE 1=1"
        params: list[Any] = []
        if source:
            query += " AND source = ?"
            params.append(source)
        if mode:
            query += " AND ingest_mode = ?"
            params.append(mode)
        with self._lock:
            row = self._conn.execute(query, params).fetchone()
        return int(row["c"]) if row else 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> "SeenStore":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


# ---------------------------------------------------------------------------
# Parquet + RustFS (S3)
# ---------------------------------------------------------------------------


def write_parquet(records: Sequence[dict[str, Any]], path: str | Path) -> Path:
    """Ghi records thành Parquet nén Snappy đúng schema 9 cột string."""
    if not records:
        raise ValueError("Không có record để ghi Parquet")
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    columns: dict[str, list[str]] = {}
    for field in SCHEMA_FIELDS:
        values: list[str] = []
        for record in records:
            value = record.get(field)
            values.append("" if value is None else str(value))
        columns[field] = values
    table = pa.table(columns, schema=PARQUET_SCHEMA)
    pq.write_table(table, str(target), compression="snappy")
    return target


class S3Storage:
    """Wrapper boto3 cho RustFS."""

    def __init__(
        self,
        endpoint: str = S3_ENDPOINT,
        access_key: str = S3_ACCESS_KEY,
        secret_key: str = S3_SECRET_KEY,
        bucket: str = S3_BUCKET,
        region: str = S3_REGION,
    ) -> None:
        self.endpoint = endpoint
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
            config=BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 5, "mode": "standard"},
                connect_timeout=10,
                read_timeout=120,
            ),
        )

    def ensure_bucket(self) -> None:
        try:
            self.client.head_bucket(Bucket=self.bucket)
            logger.info("S3 bucket đã tồn tại: %s", self.bucket)
            return
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code not in {"404", "NoSuchBucket", "NotFound", "403"}:
                raise
        try:
            self.client.create_bucket(Bucket=self.bucket)
            logger.info("Đã tạo S3 bucket: %s", self.bucket)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                logger.info("S3 bucket đã tồn tại: %s", self.bucket)
                return
            # Một số bản RustFS trả 200/409 khác mã; kiểm tra lại head_bucket.
            try:
                self.client.head_bucket(Bucket=self.bucket)
                return
            except ClientError:
                raise exc

    def upload_file(self, local_path: str | Path, key: str) -> str:
        self.ensure_bucket()
        self.client.upload_file(str(local_path), self.bucket, key)
        return f"s3://{self.bucket}/{key}"

    def download_file(self, key: str, local_path: str | Path) -> Path:
        target = Path(local_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        self.client.download_file(self.bucket, key, str(target))
        return target

    def list_keys(self, prefix: str) -> list[str]:
        paginator = self.client.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []) or []:
                key = obj.get("Key")
                if key:
                    keys.append(str(key))
        return sorted(keys)


def upload_backfill_batch(
    records: Sequence[dict[str, Any]],
    *,
    source: str,
    batch_idx: int,
    run_ts: str,
    s3: S3Storage,
    cache_dir: str | Path = BACKFILL_CACHE_DIR,
    prefix: str = S3_BACKFILL_PREFIX,
) -> dict[str, Any]:
    """Ghi 1 batch Parquet Snappy, mirror local và upload RustFS."""
    filename = f"batch_{run_ts}_{batch_idx:04d}.parquet"
    key = f"{prefix}/source={source}/{filename}"
    local_path = Path(cache_dir) / f"source={source}" / filename
    write_parquet(records, local_path)
    s3_url = s3.upload_file(local_path, key)
    return {
        "source": source,
        "batch_idx": batch_idx,
        "count": len(records),
        "local_path": str(local_path),
        "s3_key": key,
        "s3_url": s3_url,
        "bytes": local_path.stat().st_size,
    }


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------


def _wait_for_kafka_admin(
    broker: str, topic: str, partitions: int, wait_seconds: int = KAFKA_WAIT_SECONDS
) -> None:
    deadline = time.monotonic() + max(1, wait_seconds)
    attempt = 0
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        attempt += 1
        admin = None
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=[b.strip() for b in broker.split(",") if b.strip()],
                request_timeout_ms=10000,
                api_version_auto_timeout_ms=10000,
                client_id="lakehouse-crawler-admin",
            )
            topics = admin.list_topics()
            if topic not in topics:
                try:
                    admin.create_topics(
                        [
                            NewTopic(
                                name=topic,
                                num_partitions=partitions,
                                replication_factor=1,
                            )
                        ],
                        validate_only=False,
                    )
                    logger.info("Đã tạo Kafka topic %s (%d partitions)", topic, partitions)
                except TopicAlreadyExistsError:
                    pass
            return
        except (NoBrokersAvailable, KafkaError, OSError) as exc:
            last_error = exc
            logger.warning(
                "Kafka chưa sẵn sàng (lần %d): %s - thử lại sau 3s",
                attempt,
                exc,
            )
            time.sleep(3)
        finally:
            if admin is not None:
                try:
                    admin.close()
                except Exception:  # pragma: no cover - best effort
                    pass
    raise RuntimeError(
        f"Không kết nối được Kafka tại {broker} sau {wait_seconds}s: {last_error}"
    )


def create_kafka_producer(
    broker: str = KAFKA_BROKER,
    topic: str = KAFKA_TOPIC,
    *,
    partitions: int = KAFKA_PARTITIONS,
    wait_seconds: int = KAFKA_WAIT_SECONDS,
) -> KafkaProducer:
    """Chờ Kafka sẵn sàng, đảm bảo topic tồn tại rồi tạo producer nén gzip."""
    _wait_for_kafka_admin(broker, topic, partitions, wait_seconds)

    def _key_serializer(key: Any) -> bytes | None:
        if key is None:
            return None
        return key.encode("utf-8") if isinstance(key, str) else bytes(key)

    def _value_serializer(value: Any) -> bytes:
        if isinstance(value, bytes):
            return value
        if isinstance(value, str):
            return value.encode("utf-8")
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )

    last_error: Exception | None = None
    for attempt in range(1, 11):
        try:
            return KafkaProducer(
                bootstrap_servers=[b.strip() for b in broker.split(",") if b.strip()],
                key_serializer=_key_serializer,
                value_serializer=_value_serializer,
                compression_type="gzip",
                max_request_size=KAFKA_MAX_REQUEST_SIZE,
                acks=KAFKA_ACKS if KAFKA_ACKS == "all" else int(KAFKA_ACKS)
                if str(KAFKA_ACKS).isdigit()
                else KAFKA_ACKS,
                retries=10,
                linger_ms=10,
                batch_size=65536,
                buffer_memory=64 * 1024 * 1024,
                request_timeout_ms=60000,
                max_block_ms=120000,
                client_id="lakehouse-crawler",
            )
        except (NoBrokersAvailable, KafkaError, OSError) as exc:
            last_error = exc
            logger.warning("Tạo KafkaProducer lỗi (lần %d): %s", attempt, exc)
            time.sleep(3)
    raise RuntimeError(f"Không tạo được KafkaProducer: {last_error}")


def produce_record(
    producer: KafkaProducer,
    topic: str,
    record: dict[str, Any],
    *,
    key: str | None = None,
    wait: bool = True,
    timeout: float = 60.0,
) -> Any:
    """Gửi 1 record JSON UTF-8 lên Kafka; key mặc định global_article_id."""
    default_key = (
        record.get("global_article_id")
        or record.get("article_id")
        or record.get("source_article_id")
        or ""
    )
    future = producer.send(topic, key=key or str(default_key), value=record)
    if wait:
        return future.get(timeout=timeout)
    return future


def flush_producer(producer: KafkaProducer, timeout: float = 60.0) -> None:
    producer.flush(timeout=timeout)
