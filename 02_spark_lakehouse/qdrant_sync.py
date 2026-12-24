"""Đồng bộ bài viết Silver lên Qdrant Cloud (AGENTS.md mục 5.5).

- Collection mặc định ``vn-news-lakehouse`` (đọc ``QDRANT_COLLECTION``).
- Vector 384 chiều, ``Distance.COSINE``, model ``intfloat/multilingual-e5-small``.
- ``point_id`` là UUID5 tất định từ ``global_article_id``.
- Payload gọn: chỉ 9 trường theo hợp đồng, tuyệt đối không lưu ``raw_html``/``text``/``blocks``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import uuid
from pathlib import Path
from typing import Any, Iterable, Mapping

try:  # chạy trong package hoặc spark-submit script
    from . import transforms as _transforms
except ImportError:  # pragma: no cover
    import transforms as _transforms  # type: ignore[no-redef]

logger = logging.getLogger("lakehouse.qdrant")

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_QDRANT_COLLECTION = "vn-news-lakehouse"
EMBEDDING_MODEL = "intfloat/multilingual-e5-small"
VECTOR_SIZE = 384

# Namespace cố định để mọi job (Spark live / Colab backfill / Streamlit query)
# sinh cùng point_id cho cùng global_article_id.
POINT_NAMESPACE = uuid.uuid5(
    uuid.NAMESPACE_URL, "https://github.com/ntquang-0410/vn-news-bigdata/qdrant/articles"
)

PAYLOAD_FIELDS: tuple[str, ...] = (
    "global_article_id",
    "title",
    "sapo",
    "source",
    "category_name",
    "published_date",
    "canonical_url",
    "thumbnail_url",
    "comment_total",
)
FORBIDDEN_PAYLOAD_FIELDS = frozenset({"raw_html", "blocks", "text", "html"})

# Payload index cho các trường lọc nhanh trong Streamlit RAG (0.5 vCPU / 1 GiB RAM)
PAYLOAD_INDEX_FIELDS: tuple[str, ...] = ("source", "category_name", "published_date")


def _load_env() -> None:
    """Đọc ``.env``; ưu tiên python-dotenv, có fallback parser tối giản."""
    candidates = [Path.cwd() / ".env", REPO_ROOT / ".env"]
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover - fallback khi thiếu python-dotenv
        for candidate in candidates:
            if not candidate.is_file():
                continue
            for raw_line in candidate.read_text(
                encoding="utf-8", errors="replace"
            ).splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                raw_key, raw_value = line.split("=", 1)
                key = raw_key.strip()
                if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                    continue
                if raw_key != raw_key.rstrip():
                    continue
                value = raw_value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
                    value = value[1:-1]
                os.environ.setdefault(key, value)
        return
    for candidate in candidates:
        if candidate.is_file():
            load_dotenv(candidate, override=False)


def get_qdrant_config() -> dict[str, str]:
    _load_env()
    return {
        "url": os.getenv("QDRANT_URL", "").strip(),
        "api_key": os.getenv("QDRANT_API_KEY", "").strip(),
        "collection": os.getenv("QDRANT_COLLECTION", DEFAULT_QDRANT_COLLECTION).strip()
        or DEFAULT_QDRANT_COLLECTION,
    }


def qdrant_configured() -> bool:
    cfg = get_qdrant_config()
    return bool(cfg["url"] and cfg["api_key"])


def point_id_for(global_article_id: str) -> str:
    """Deterministic UUID5 từ ``global_article_id``."""
    key = _transforms.normalize_nfc(str(global_article_id or "").strip())
    return str(uuid.uuid5(POINT_NAMESPACE, key))


def embedding_text_for(title: Any, sapo: Any) -> str:
    """Tiền tố ``passage:`` cho tài liệu theo hợp đồng E5."""
    return f"passage: {title or ''}. {sapo or ''}"


def build_qdrant_payload(article: Mapping[str, Any]) -> dict[str, Any]:
    """Tạo payload gọn đúng 9 trường Mục 5.5."""
    payload: dict[str, Any] = {
        "global_article_id": str(article.get("global_article_id") or ""),
        "title": str(article.get("title") or ""),
        "sapo": str(article.get("sapo") or ""),
        "source": str(article.get("source") or ""),
        "category_name": str(article.get("category_name") or ""),
        "published_date": str(article.get("published_date") or ""),
        "canonical_url": str(article.get("canonical_url") or ""),
        "thumbnail_url": str(article.get("thumbnail_url") or ""),
        "comment_total": int(article.get("comment_total") or 0),
    }
    # Đảm bảo chỉ có đúng các trường hợp đồng, không rò rỉ text/raw_html/blocks
    assert set(payload) == set(PAYLOAD_FIELDS)
    return payload


def create_qdrant_client(url: str | None = None, api_key: str | None = None):
    from qdrant_client import QdrantClient

    cfg = get_qdrant_config()
    target_url = url or cfg["url"]
    key = api_key or cfg["api_key"]
    if not target_url:
        raise RuntimeError("Thiếu QDRANT_URL trong biến môi trường/.env")
    return QdrantClient(url=target_url, api_key=key or None, timeout=60)


def _collection_exists(client, collection_name: str) -> bool:
    if hasattr(client, "collection_exists"):
        try:
            return bool(client.collection_exists(collection_name))
        except Exception:  # noqa: BLE001
            pass
    try:
        collections = client.get_collections().collections
        return any(
            getattr(item, "name", None) == collection_name for item in collections
        )
    except Exception:  # noqa: BLE001
        return False


def _scalar_quantization():
    """INT8 scalar quantization nén 4x, luôn giữ trên RAM để tìm kiếm nhanh."""
    from qdrant_client.models import (
        ScalarQuantization,
        ScalarQuantizationConfig,
        ScalarType,
    )

    return ScalarQuantization(
        scalar=ScalarQuantizationConfig(
            type=ScalarType.INT8,
            quantile=0.99,
            always_ram=True,
        )
    )


def _create_optimized_collection(client, collection_name: str) -> None:
    from qdrant_client.models import Distance, HnswConfigDiff, VectorParams

    client.create_collection(
        collection_name=collection_name,
        vectors_config=VectorParams(
            size=VECTOR_SIZE, distance=Distance.COSINE, on_disk=True
        ),
        quantization_config=_scalar_quantization(),
        hnsw_config=HnswConfigDiff(on_disk=False),
    )
    logger.info(
        "Đã tạo Qdrant collection %s (%d chiều, COSINE, on_disk=True, INT8 always_ram, HNSW in-RAM)",
        collection_name,
        VECTOR_SIZE,
    )


def _update_optimized_collection(client, collection_name: str) -> None:
    from qdrant_client.models import HnswConfigDiff, VectorParamsDiff

    client.update_collection(
        collection_name=collection_name,
        vectors_config={"": VectorParamsDiff(on_disk=True)},
        quantization_config=_scalar_quantization(),
        hnsw_config=HnswConfigDiff(on_disk=False),
    )
    logger.info(
        "Đã cập nhật cấu hình tối ưu cho collection %s (giữ nguyên toàn bộ points)",
        collection_name,
    )


def ensure_payload_indexes(client, collection_name: str | None = None) -> list[str]:
    """Tạo Payload Index KEYWORD cho source/category_name/published_date (idempotent)."""
    from qdrant_client.models import PayloadSchemaType

    name = collection_name or get_qdrant_config()["collection"]
    existing: set[str] = set()
    try:
        info = client.get_collection(name)
        payload_schema = getattr(info, "payload_schema", None) or {}
        existing = set(payload_schema.keys())
    except Exception as exc:  # noqa: BLE001
        logger.debug("Không đọc được payload_schema của %s: %s", name, exc)

    created: list[str] = []
    for field in PAYLOAD_INDEX_FIELDS:
        if field in existing:
            logger.info("Payload index %s.%s đã tồn tại, bỏ qua", name, field)
            continue
        try:
            client.create_payload_index(
                collection_name=name,
                field_name=field,
                field_schema=PayloadSchemaType.KEYWORD,
            )
            created.append(field)
            logger.info("Đã tạo payload index KEYWORD %s.%s", name, field)
        except Exception as exc:  # noqa: BLE001 - bỏ qua an toàn nếu index đã tồn tại
            message = str(exc).lower()
            if "already" in message or "exists" in message:
                logger.info("Payload index %s.%s đã tồn tại, bỏ qua", name, field)
            else:
                logger.warning("Không tạo được payload index %s.%s: %s", name, field, exc)
    return created


def ensure_collection(client, collection_name: str | None = None) -> bool:
    """Tạo collection 384 chiều COSINE tối ưu nếu chưa có. Trả về True nếu vừa tạo mới."""
    name = collection_name or get_qdrant_config()["collection"]
    if _collection_exists(client, name):
        ensure_payload_indexes(client, name)
        return False
    _create_optimized_collection(client, name)
    ensure_payload_indexes(client, name)
    return True


def ensure_collection_optimized(
    client, collection_name: str | None = None
) -> bool:
    """Idempotent: tạo mới hoặc cập nhật collection hiện có sang cấu hình tối ưu.

    - Collection chưa có: tạo mới VectorParams(on_disk=True) + INT8 always_ram + HNSW in-RAM.
    - Collection đã có: update_collection với VectorParamsDiff(on_disk=True) + INT8 +
      HnswConfigDiff(on_disk=False), không xóa/không làm mất points hiện có.
    - Luôn đảm bảo 3 payload index KEYWORD cho lọc metadata RAG.
    Trả về True nếu vừa tạo collection mới, False nếu chỉ cập nhật collection có sẵn.
    """
    name = collection_name or get_qdrant_config()["collection"]
    created = False
    if not _collection_exists(client, name):
        _create_optimized_collection(client, name)
        created = True
    else:
        _update_optimized_collection(client, name)
    ensure_payload_indexes(client, name)
    return created


def collection_summary(client, collection_name: str | None = None) -> dict[str, Any]:
    """Tóm tắt cấu hình collection để xác nhận sau khi tối ưu."""
    name = collection_name or get_qdrant_config()["collection"]
    info = client.get_collection(name)
    config = getattr(info, "config", None)
    params = getattr(config, "params", None)
    vectors = getattr(params, "vectors", None)
    if isinstance(vectors, Mapping):
        vectors = vectors.get("") or next(iter(vectors.values()), None)
    quantization = getattr(config, "quantization_config", None)
    hnsw = getattr(config, "hnsw_config", None)

    def _serialize(value: Any) -> Any:
        if value is None or isinstance(value, (str, int, float, bool, list, dict)):
            return value
        model_dump = getattr(value, "model_dump", None)
        if callable(model_dump):
            try:
                return model_dump()
            except Exception:  # noqa: BLE001
                return str(value)
        return str(value)

    status = getattr(info, "status", None)
    schema = getattr(info, "payload_schema", None) or {}
    try:
        indexes = sorted(schema.keys())
    except Exception:  # noqa: BLE001
        indexes = []
    return {
        "collection": name,
        "status": str(getattr(status, "value", status)),
        "points_count": getattr(info, "points_count", None),
        "on_disk": getattr(vectors, "on_disk", None),
        "quantization_config": _serialize(quantization),
        "hnsw_config": _serialize(hnsw),
        "payload_indexes": indexes,
    }


_EMBEDDING_MODEL_CACHE: dict[str, Any] = {}


def release_embedding_model() -> None:
    """Giải phóng model embedding khỏi RAM driver trước khi chạy MLlib Gold."""
    import gc

    _EMBEDDING_MODEL_CACHE.clear()
    gc.collect()


def get_embedding_model(model_name: str = EMBEDDING_MODEL):
    """Lazy-load SentenceTransformer (tránh tải model khi chỉ chạy unit test payload)."""
    if model_name not in _EMBEDDING_MODEL_CACHE:
        from sentence_transformers import SentenceTransformer

        device = os.getenv("EMBEDDING_DEVICE", "").strip() or None
        kwargs = {"device": device} if device else {}
        logger.info("Đang tải model embedding %s", model_name)
        _EMBEDDING_MODEL_CACHE[model_name] = SentenceTransformer(model_name, **kwargs)
    return _EMBEDDING_MODEL_CACHE[model_name]


def embed_texts(
    texts: Iterable[str],
    *,
    model=None,
    model_name: str = EMBEDDING_MODEL,
    batch_size: int = 32,
) -> list[list[float]]:
    items = list(texts)
    if not items:
        return []
    embedder = model if model is not None else get_embedding_model(model_name)
    vectors = embedder.encode(
        items,
        batch_size=batch_size,
        normalize_embeddings=True,
        show_progress_bar=False,
    )
    return [v.tolist() if hasattr(v, "tolist") else list(v) for v in vectors]


def upsert_articles(
    articles: Iterable[Mapping[str, Any]],
    *,
    client=None,
    collection_name: str | None = None,
    embedder=None,
    model_name: str = EMBEDDING_MODEL,
    batch_size: int = 64,
) -> int:
    """Nhúng ``passage: title. sapo`` và upsert theo UUID5 lên Qdrant Cloud."""
    from qdrant_client.models import PointStruct

    rows: list[Mapping[str, Any]] = []
    seen: dict[str, Mapping[str, Any]] = {}
    for row in articles:
        gid = str(row.get("global_article_id") or "").strip()
        if not gid:
            continue
        seen[gid] = row
    rows = list(seen.values())
    if not rows:
        return 0

    cfg = get_qdrant_config()
    target_client = client if client is not None else create_qdrant_client()
    target_collection = collection_name or cfg["collection"]
    ensure_collection(target_client, target_collection)

    total = 0
    for start in range(0, len(rows), max(1, int(batch_size))):
        batch = rows[start : start + max(1, int(batch_size))]
        texts = [
            embedding_text_for(row.get("title"), row.get("sapo")) for row in batch
        ]
        vectors = embed_texts(
            texts, model=embedder, model_name=model_name, batch_size=batch_size
        )
        points = [
            PointStruct(
                id=point_id_for(str(row.get("global_article_id"))),
                vector=vector,
                payload=build_qdrant_payload(row),
            )
            for row, vector in zip(batch, vectors)
        ]
        target_client.upsert(
            collection_name=target_collection, points=points, wait=True
        )
        total += len(points)
    return total


def sync_articles_df(
    articles_df,
    *,
    batch_size: int = 64,
    limit: int = 0,
    client=None,
    collection_name: str | None = None,
    embedder=None,
    model_name: str = EMBEDDING_MODEL,
) -> int:
    """Đọc các bài mới từ DataFrame Silver và upsert từng lô lên Qdrant."""
    columns = [
        "global_article_id",
        "title",
        "sapo",
        "source",
        "category_name",
        "published_date",
        "canonical_url",
        "thumbnail_url",
        "comment_total",
    ]
    selected = articles_df.select(*columns)
    if limit and int(limit) > 0:
        selected = selected.limit(int(limit))

    total = 0
    buffer: list[dict[str, Any]] = []
    for row in selected.toLocalIterator():
        buffer.append(row.asDict(recursive=False))
        if len(buffer) >= max(1, int(batch_size)):
            total += upsert_articles(
                buffer,
                client=client,
                collection_name=collection_name,
                embedder=embedder,
                model_name=model_name,
                batch_size=batch_size,
            )
            buffer = []
    if buffer:
        total += upsert_articles(
            buffer,
            client=client,
            collection_name=collection_name,
            embedder=embedder,
            model_name=model_name,
            batch_size=batch_size,
        )
    return total


# ---------------------------------------------------------------------------
# CLI nhẹ: python 02_spark_lakehouse/qdrant_sync.py --optimize-collection
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Đồng bộ/tối ưu Qdrant Cloud cho Vietnam News Lakehouse"
    )
    parser.add_argument(
        "--optimize-collection",
        action="store_true",
        help="Áp dụng INT8 + on_disk + payload indexes lên collection hiện có (idempotent)",
    )
    parser.add_argument(
        "--collection",
        default=None,
        help="Tên collection (mặc định QDRANT_COLLECTION hoặc vn-news-lakehouse)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.optimize_collection:
        parser.print_help()
        return 0

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    for noisy in ("httpx", "httpx2", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    client = create_qdrant_client()
    name = args.collection or get_qdrant_config()["collection"]
    created = ensure_collection_optimized(client, name)
    summary = collection_summary(client, name)
    summary["action"] = "created" if created else "updated"
    print(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
