"""Đồng bộ bài viết Silver lên Qdrant Cloud (AGENTS.md mục 5.5).

- Collection mặc định ``vn-news-lakehouse`` (đọc ``QDRANT_COLLECTION``).
- Vector 384 chiều, ``Distance.COSINE``, model ``intfloat/multilingual-e5-small``.
- ``point_id`` là UUID5 tất định từ ``global_article_id``.
- Payload gọn: chỉ 9 trường theo hợp đồng, tuyệt đối không lưu ``raw_html``/``text``/``blocks``.
"""

from __future__ import annotations

import logging
import os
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


def _load_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover
        return
    for candidate in (Path.cwd() / ".env", REPO_ROOT / ".env"):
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


def ensure_collection(client, collection_name: str | None = None) -> bool:
    """Tạo collection 384 chiều COSINE nếu chưa có. Trả về True nếu vừa tạo mới."""
    from qdrant_client.models import Distance, VectorParams

    cfg = get_qdrant_config()
    name = collection_name or cfg["collection"]
    exists = False
    if hasattr(client, "collection_exists"):
        try:
            exists = bool(client.collection_exists(name))
        except Exception:  # noqa: BLE001
            exists = False
    if not exists:
        try:
            collections = client.get_collections().collections
            exists = any(c.name == name for c in collections)
        except Exception:  # noqa: BLE001
            exists = False
    if exists:
        return False
    client.create_collection(
        collection_name=name,
        vectors_config=VectorParams(size=VECTOR_SIZE, distance=Distance.COSINE),
    )
    logger.info("Đã tạo Qdrant collection %s (%d chiều, COSINE)", name, VECTOR_SIZE)
    return True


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
