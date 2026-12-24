"""Đồng bộ Full-Text Chunking + Embedding lên LanceDB trên Azure ADLS Gen2.

Thiết kế cho quy mô 150.000+ bài báo mà không bị giới hạn RAM 1 GiB của Qdrant Free:
- Đọc/ghi LanceDB trực tiếp trên ``az://<container>/lancedb`` qua ``storage_options``
  (account_name/account_key lấy từ ``AZURE_STORAGE_ACCOUNT``/``AZURE_STORAGE_KEY``).
- Cắt bài báo thành chunk tiếng Việt (NFC, ưu tiên đoạn văn, không cắt giữa từ).
- Nhúng ``passage: [category_name] title. chunk_text`` bằng
  ``intfloat/multilingual-e5-small`` (384 chiều, cosine).
- Ghi idempotent bằng ``table.merge_insert("chunk_id")``.
- Tạo FTS index (BM25) và IVF-PQ vector index khi đủ lớn (>= 10.000 chunks).
"""

from __future__ import annotations

import argparse
import gc
import json
import logging
import math
import os
import re
import sys
import unicodedata
import warnings
from datetime import timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping

import pyarrow as pa

logger = logging.getLogger("lakehouse.lancedb")

REPO_ROOT = Path(__file__).resolve().parent.parent
VECTOR_SIZE = 384
EMBEDDING_MODEL = "intfloat/multilingual-e5-small"
DEFAULT_TABLE_NAME = "vn_news_chunks"
DEFAULT_LANCEDB_URI = "az://lakehouse/lancedb"
VECTOR_INDEX_MIN_ROWS = 10_000
# optimize() mặc định xóa các phiên bản cũ hơn 7 ngày; giữ lại để còn khôi phục
INDEX_KEEP_VERSIONS = timedelta(days=3650)
DEFAULT_CHUNK_SIZE = 900
DEFAULT_CHUNK_OVERLAP = 150

CHUNK_COLUMNS: tuple[str, ...] = (
    "chunk_id",
    "global_article_id",
    "chunk_index",
    "chunk_text",
    "title",
    "sapo",
    "source",
    "category_name",
    "published_date",
    "canonical_url",
    "thumbnail_url",
    "comment_total",
    "vector",
)

LANCEDB_SCHEMA = pa.schema(
    [
        ("chunk_id", pa.string()),
        ("global_article_id", pa.string()),
        ("chunk_index", pa.int32()),
        ("chunk_text", pa.string()),
        ("title", pa.string()),
        ("sapo", pa.string()),
        ("source", pa.string()),
        ("category_name", pa.string()),
        ("published_date", pa.string()),
        ("canonical_url", pa.string()),
        ("thumbnail_url", pa.string()),
        ("comment_total", pa.int64()),
        ("vector", pa.list_(pa.float32(), VECTOR_SIZE)),
    ]
)


# ---------------------------------------------------------------------------
# Env + kết nối LanceDB
# ---------------------------------------------------------------------------


def _load_env() -> None:
    candidates = [Path.cwd() / ".env", REPO_ROOT / ".env"]
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover - fallback tối giản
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


def get_lancedb_config() -> dict[str, str]:
    _load_env()
    container = os.getenv("AZURE_STORAGE_CONTAINER", "lakehouse").strip() or "lakehouse"
    account = (
        os.getenv("AZURE_STORAGE_ACCOUNT")
        or os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
        or ""
    ).strip()
    storage_key = (
        os.getenv("AZURE_STORAGE_KEY") or os.getenv("AZURE_STORAGE_ACCOUNT_KEY") or ""
    ).strip()
    uri = os.getenv("LANCEDB_URI", "").strip() or f"az://{container}/lancedb"
    table_name = (
        os.getenv("LANCEDB_TABLE", DEFAULT_TABLE_NAME).strip()
        or DEFAULT_TABLE_NAME
    )
    return {
        "uri": uri,
        "table": table_name,
        "account": account,
        "account_key": storage_key,
        "container": container,
    }


def connect_lancedb(
    uri: str | None = None,
    local_path: str | Path | None = None,
):
    """Kết nối LanceDB local (test) hoặc Azure ``az://<container>/lancedb``."""
    import lancedb

    if local_path is not None:
        return lancedb.connect(str(Path(local_path).expanduser()))

    cfg = get_lancedb_config()
    target_uri = (uri or cfg["uri"]).strip()
    storage_options: dict[str, str] | None = None
    if target_uri.startswith("az://"):
        account = cfg["account"]
        account_key = cfg["account_key"]
        if not account or not account_key:
            raise RuntimeError(
                "Thiếu AZURE_STORAGE_ACCOUNT/AZURE_STORAGE_KEY để kết nối LanceDB az://"
            )
        storage_options = {
            "account_name": account,
            "account_key": account_key,
        }
    return lancedb.connect(target_uri, storage_options=storage_options)


# ---------------------------------------------------------------------------
# Chunking tiếng Việt
# ---------------------------------------------------------------------------


def _normalize_text(value: Any) -> str:
    if value is None:
        return ""
    text = unicodedata.normalize("NFC", str(value))
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in text.split("\n")]
    return "\n".join(line for line in lines if line)


def _boundary_before(text: str, start: int, end: int, min_boundary: int) -> int:
    """Tìm điểm cắt ưu tiên đoạn văn > câu > khoảng trắng, không cắt giữa từ."""
    # 1) ưu tiên xuống đoạn/xuống dòng gần cuối cửa sổ nhất
    idx = text.rfind("\n", min_boundary, end)
    if idx > start:
        return idx
    # 2) ưu tiên dấu kết câu theo sau bởi khoảng trắng
    best_sentence = -1
    for match in re.finditer(r"[.!?;:](?=\s|$)", text[min_boundary:end]):
        best_sentence = min_boundary + match.end()
    if best_sentence > start:
        return best_sentence
    # 3) cắt tại khoảng trắng gần cuối nhất để không đứt giữa từ
    idx = text.rfind(" ", min_boundary, end)
    if idx > start:
        return idx
    idx = text.rfind(" ", start + 1, end)
    if idx > start:
        return idx
    return end


def _split_into_chunks(text: str, chunk_size: int, chunk_overlap: int) -> list[str]:
    if not text:
        return [""]
    chunk_size = max(1, int(chunk_size))
    chunk_overlap = max(0, int(chunk_overlap))
    if chunk_overlap >= chunk_size:
        chunk_overlap = max(0, chunk_size - 1)
    if len(text) <= chunk_size:
        return [text.strip() or text]

    chunks: list[str] = []
    start = 0
    length = len(text)
    while start < length:
        end = min(start + chunk_size, length)
        if end < length:
            min_boundary = start + max(1, chunk_size // 2)
            end = _boundary_before(text, start, end, min_boundary)
            if end <= start:
                end = min(start + chunk_size, length)
        chunk = text[start:end].strip()
        if chunk:
            chunks.append(chunk)
        if end >= length:
            break
        next_start = max(start + 1, end - chunk_overlap)
        # Không bắt đầu chunk mới giữa một từ
        if next_start < length and next_start > 0:
            if not text[next_start - 1].isspace() and not text[next_start].isspace():
                match = re.search(r"\s", text[next_start:end])
                if match:
                    next_start = next_start + match.end()
                else:
                    next_start = end
        if next_start <= start:
            next_start = end
        start = next_start
    return chunks or [""]


def chunk_article_text(
    title: Any,
    sapo: Any,
    text: Any,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    chunk_overlap: int = DEFAULT_CHUNK_OVERLAP,
    *,
    global_article_id: str = "",
    category_name: Any = "",
) -> list[dict[str, Any]]:
    """Cắt bài báo tiếng Việt thành chunk có overlap, tối thiểu 1 chunk/bài.

    Trả về list dict gồm ``chunk_id``, ``chunk_index``, ``chunk_text`` và
    ``embedding_text`` = ``f"passage: [{category_name}] {title}. {chunk_text}"``.
    """
    norm_title = _normalize_text(title)
    norm_sapo = _normalize_text(sapo)
    norm_text = _normalize_text(text)
    source_text = norm_text or norm_sapo or norm_title
    chunks = _split_into_chunks(source_text, chunk_size, chunk_overlap)

    gid = str(global_article_id or "").strip() or "article"
    category = _normalize_text(category_name)
    result: list[dict[str, Any]] = []
    for idx, chunk_text in enumerate(chunks):
        embedding_text = f"passage: [{category}] {norm_title}. {chunk_text}"
        result.append(
            {
                "chunk_id": f"{gid}_c{idx:03d}",
                "chunk_index": idx,
                "chunk_text": chunk_text,
                "embedding_text": embedding_text,
            }
        )
    return result


# ---------------------------------------------------------------------------
# Embedding
# ---------------------------------------------------------------------------

_EMBEDDING_MODEL_CACHE: dict[str, Any] = {}


def release_embedding_model() -> None:
    _EMBEDDING_MODEL_CACHE.clear()
    gc.collect()


def get_embedding_model(model_name: str = EMBEDDING_MODEL):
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
    model: Any = None,
    model_name: str = EMBEDDING_MODEL,
    batch_size: int = 64,
) -> list[list[float]]:
    items = list(texts)
    if not items:
        return []
    embedder = model if model is not None else get_embedding_model(model_name)
    vectors = embedder.encode(
        items,
        batch_size=max(1, int(batch_size)),
        normalize_embeddings=True,
        convert_to_numpy=True,
        show_progress_bar=False,
    )
    return [v.tolist() if hasattr(v, "tolist") else list(v) for v in vectors]


# ---------------------------------------------------------------------------
# Ghi / merge_insert + indexes
# ---------------------------------------------------------------------------


def _iter_article_rows(articles: Any) -> Iterable[Mapping[str, Any]]:
    if hasattr(articles, "to_pylist"):
        rows = articles.to_pylist()
    elif isinstance(articles, Mapping):
        rows = [articles]
    elif hasattr(articles, "to_dict") and not isinstance(articles, Iterable):
        rows = articles.to_dict("records")
    else:
        rows = articles
    for row in rows:
        if isinstance(row, Mapping):
            yield row


def _chunk_row_for_article(
    row: Mapping[str, Any],
    *,
    chunk_size: int,
    chunk_overlap: int,
) -> list[dict[str, Any]]:
    gid = str(row.get("global_article_id") or "").strip()
    if not gid:
        return []
    title = row.get("title") or ""
    sapo = row.get("sapo") or ""
    text = row.get("text") or ""
    category_name = row.get("category_name") or ""
    chunks = chunk_article_text(
        title,
        sapo,
        text,
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        global_article_id=gid,
        category_name=category_name,
    )
    out: list[dict[str, Any]] = []
    for chunk in chunks:
        out.append(
            {
                "chunk_id": chunk["chunk_id"],
                "global_article_id": gid,
                "chunk_index": int(chunk["chunk_index"]),
                "chunk_text": chunk["chunk_text"],
                "_embedding_text": chunk["embedding_text"],
                "title": str(title or ""),
                "sapo": str(sapo or ""),
                "source": str(row.get("source") or ""),
                "category_name": str(category_name or ""),
                "published_date": str(row.get("published_date") or ""),
                "canonical_url": str(row.get("canonical_url") or ""),
                "thumbnail_url": str(row.get("thumbnail_url") or ""),
                "comment_total": int(row.get("comment_total") or 0),
            }
        )
    return out


def _table_exists(db, table_name: str) -> bool:
    if hasattr(db, "table_exists"):
        try:
            return bool(db.table_exists([table_name]))
        except Exception:  # noqa: BLE001
            pass
    try:
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            return table_name in set(db.table_names())
    except Exception:  # noqa: BLE001
        return False


def _open_or_create_table(db, table_name: str):
    if _table_exists(db, table_name):
        return db.open_table(table_name)
    logger.info("Tạo mới LanceDB table %s", table_name)
    return db.create_table(table_name, schema=LANCEDB_SCHEMA)


def _merge_chunk_batch(
    db,
    table_name: str,
    table,
    chunk_rows: list[dict[str, Any]],
    *,
    embedder: Any,
    model_name: str,
    embed_batch_size: int,
):
    if not chunk_rows:
        return table, 0
    if table is None:
        table = _open_or_create_table(db, table_name)
    texts = [chunk["_embedding_text"] for chunk in chunk_rows]
    vectors = embed_texts(
        texts,
        model=embedder,
        model_name=model_name,
        batch_size=embed_batch_size,
    )
    data: list[dict[str, Any]] = []
    for chunk, vector in zip(chunk_rows, vectors):
        data.append(
            {
                "chunk_id": chunk["chunk_id"],
                "global_article_id": chunk["global_article_id"],
                "chunk_index": chunk["chunk_index"],
                "chunk_text": chunk["chunk_text"],
                "title": chunk["title"],
                "sapo": chunk["sapo"],
                "source": chunk["source"],
                "category_name": chunk["category_name"],
                "published_date": chunk["published_date"],
                "canonical_url": chunk["canonical_url"],
                "thumbnail_url": chunk["thumbnail_url"],
                "comment_total": chunk["comment_total"],
                "vector": vector,
            }
        )
    (
        table.merge_insert("chunk_id")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute(data)
    )
    return table, len(data)


def upsert_articles_to_lancedb(
    articles: Any,
    table_name: str | None = None,
    *,
    db=None,
    local_path: str | Path | None = None,
    uri: str | None = None,
    embedder: Any = None,
    model_name: str = EMBEDDING_MODEL,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    chunk_overlap: int = DEFAULT_CHUNK_OVERLAP,
    embed_batch_size: int = 64,
    upsert_batch_size: int = 500,
    create_indexes: bool = False,
    vector_index_min_rows: int = VECTOR_INDEX_MIN_ROWS,
) -> int:
    """Chunk + embed + merge_insert lên LanceDB (idempotent theo ``chunk_id``).

    Trả về tổng số chunk đã ghi/merge.
    """
    cfg = get_lancedb_config()
    target_table = table_name or cfg["table"]
    db_obj = db if db is not None else connect_lancedb(uri=uri, local_path=local_path)
    table = None
    buffer: list[dict[str, Any]] = []
    total = 0
    flush_size = max(1, int(upsert_batch_size))

    def flush():
        nonlocal table, buffer, total
        if not buffer:
            return
        table, written = _merge_chunk_batch(
            db_obj,
            target_table,
            table,
            buffer,
            embedder=embedder,
            model_name=model_name,
            embed_batch_size=embed_batch_size,
        )
        total += written
        buffer = []

    for article in _iter_article_rows(articles):
        chunk_rows = _chunk_row_for_article(
            article, chunk_size=chunk_size, chunk_overlap=chunk_overlap
        )
        buffer.extend(chunk_rows)
        while len(buffer) >= flush_size:
            batch = buffer[:flush_size]
            buffer = buffer[flush_size:]
            table, written = _merge_chunk_batch(
                db_obj,
                target_table,
                table,
                batch,
                embedder=embedder,
                model_name=model_name,
                embed_batch_size=embed_batch_size,
            )
            total += written
    flush()

    if table is not None and create_indexes and total > 0:
        ensure_lancedb_indexes(
            table, vector_index_min_rows=vector_index_min_rows
        )
    return total


def ensure_lancedb_indexes(
    table,
    *,
    vector_index_min_rows: int = VECTOR_INDEX_MIN_ROWS,
) -> dict[str, Any]:
    """Tạo FTS index BM25; chỉ tạo IVF-PQ vector index khi đủ nhiều chunks."""
    n_rows = int(table.count_rows())
    result: dict[str, Any] = {
        "rows": n_rows,
        "fts_index": False,
        "vector_index": False,
        "vector_index_threshold": int(vector_index_min_rows),
    }
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            table.create_fts_index("chunk_text", replace=True)
        result["fts_index"] = True
        logger.info("Đã tạo FTS index cho LanceDB table (%d chunks)", n_rows)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Không tạo được FTS index: %s", exc)

    if n_rows >= int(vector_index_min_rows):
        num_partitions = max(1, min(256, int(math.sqrt(max(1, n_rows)))))
        num_sub_vectors = 48 if VECTOR_SIZE % 48 == 0 else 16
        try:
            table.create_index(
                metric="cosine",
                vector_column_name="vector",
                index_type="IVF_PQ",
                num_partitions=num_partitions,
                num_sub_vectors=num_sub_vectors,
                replace=True,
            )
            result["vector_index"] = True
            result["num_partitions"] = num_partitions
            result["num_sub_vectors"] = num_sub_vectors
            logger.info(
                "Đã tạo IVF-PQ vector index (%d partitions, %d sub-vectors) cho %d chunks",
                num_partitions,
                num_sub_vectors,
                n_rows,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("Không tạo được IVF-PQ vector index: %s", exc)
    else:
        logger.info(
            "Bỏ qua IVF-PQ vector index: %d chunks < ngưỡng %d",
            n_rows,
            int(vector_index_min_rows),
        )
    return result


def lancedb_unindexed_rows(table) -> dict[str, int]:
    """Số chunk chưa nằm trong từng index. LanceDB phải quét thô các chunk này."""
    unindexed: dict[str, int] = {}
    for index in list(table.list_indices() or []):
        stats = table.index_stats(index.name)
        if stats is not None:
            unindexed[str(index.name)] = int(stats.num_unindexed_rows or 0)
    return unindexed


def optimize_lancedb_indexes(table) -> dict[str, Any]:
    """Nạp thêm các chunk mới vào index sẵn có, không dựng lại từ đầu.

    merge_insert không tự cập nhật index, nên cần chạy hàm này sau mỗi đợt nạp lớn.
    Các phiên bản cũ của bảng được giữ lại để còn khôi phục được.
    """
    version_before = int(table.version)
    before = lancedb_unindexed_rows(table)
    table.optimize(cleanup_older_than=INDEX_KEEP_VERSIONS)
    result = {
        "rows": int(table.count_rows()),
        "version_before": version_before,
        "version_after": int(table.version),
        "unindexed_before": before,
        "unindexed_after": lancedb_unindexed_rows(table),
    }
    logger.info("Đã cập nhật index LanceDB: %s", result)
    return result


def _index_kind(index_config) -> str:
    text = f"{getattr(index_config, 'index_type', '')} {getattr(index_config, 'type_url', '')}".upper()
    if "FTS" in text or "INVERTED" in text or "FULLTEXT" in text:
        return "fts"
    if any(token in text for token in ("IVF", "PQ", "HNSW", "VECTOR")):
        return "vector"
    return "other"


def _count_unique_articles(table, total_rows: int) -> int:
    if total_rows <= 0:
        return 0
    try:
        arrow = (
            table.search()
            .select(["global_article_id"])
            .limit(total_rows)
            .to_arrow()
        )
        return len(
            {
                str(value)
                for value in arrow.column("global_article_id").to_pylist()
                if value
            }
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Không đếm được unique articles: %s", exc)
        return 0


def lancedb_stats(
    *,
    db=None,
    table_name: str | None = None,
    local_path: str | Path | None = None,
    uri: str | None = None,
) -> dict[str, Any]:
    cfg = get_lancedb_config()
    target_table = table_name or cfg["table"]
    display_uri = (
        str(Path(local_path).expanduser().resolve())
        if local_path is not None
        else (uri or cfg["uri"])
    )
    try:
        db_obj = db if db is not None else connect_lancedb(uri=uri, local_path=local_path)
        exists_table = _table_exists(db_obj, target_table)
    except Exception as exc:  # noqa: BLE001
        return {
            "uri": display_uri,
            "table": target_table,
            "exists": False,
            "error": f"{type(exc).__name__}: {exc}",
            "total_chunks": 0,
            "unique_articles": 0,
            "fts_index": False,
            "vector_index": False,
        }
    if not exists_table:
        return {
            "uri": display_uri,
            "table": target_table,
            "exists": False,
            "total_chunks": 0,
            "unique_articles": 0,
            "fts_index": False,
            "vector_index": False,
            "payload_indexes": [],
            "indexes": [],
        }
    table = db_obj.open_table(target_table)
    total_chunks = int(table.count_rows())
    unique_articles = _count_unique_articles(table, total_chunks)
    try:
        indexes = list(table.list_indices() or [])
    except Exception as exc:  # noqa: BLE001
        logger.warning("Không đọc được list_indices: %s", exc)
        indexes = []
    try:
        unindexed_rows = lancedb_unindexed_rows(table)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Không đọc được index_stats: %s", exc)
        unindexed_rows = {}
    kinds = [_index_kind(idx) for idx in indexes]
    index_names = sorted(
        {
            str(getattr(idx, "columns", ["?"])[0])
            if getattr(idx, "columns", None)
            else str(getattr(idx, "name", "?"))
            for idx in indexes
        }
    )
    return {
        "uri": display_uri,
        "table": target_table,
        "exists": True,
        "total_chunks": total_chunks,
        "unique_articles": unique_articles,
        "avg_chunks_per_article": round(total_chunks / unique_articles, 2)
        if unique_articles
        else 0.0,
        "fts_index": "fts" in kinds,
        "vector_index": "vector" in kinds,
        "index_count": len(indexes),
        "indexes": index_names,
        "unindexed_rows": unindexed_rows,
        "schema_columns": list(table.schema.names),
    }


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )
    for noisy in ("httpx", "httpx2", "urllib3", "huggingface_hub"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Quản lý LanceDB Full-Text Chunking cho Vietnam News AI Lakehouse"
    )
    parser.add_argument(
        "--stats",
        action="store_true",
        help="In thống kê bảng LanceDB (tổng chunks, số bài, indexes)",
    )
    parser.add_argument(
        "--build-indexes",
        action="store_true",
        help="Tạo/cập nhật FTS index và IVF-PQ vector index (nếu đủ ngưỡng)",
    )
    parser.add_argument(
        "--optimize-indexes",
        action="store_true",
        help="Nạp thêm chunk mới vào index sẵn có (chạy sau mỗi đợt nạp lớn)",
    )
    parser.add_argument("--table", default=None, help="Tên bảng (mặc định LANCEDB_TABLE)")
    parser.add_argument(
        "--uri", default=None, help="Ghi đè LANCEDB_URI (mặc định az://<container>/lancedb)"
    )
    parser.add_argument(
        "--local-path", default=None, help="Dùng thư mục local (debug/offline)"
    )
    parser.add_argument(
        "--vector-index-min-rows",
        type=int,
        default=VECTOR_INDEX_MIN_ROWS,
        help="Ngưỡng số chunk để tạo IVF-PQ vector index (mặc định 10000)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)
    cfg = get_lancedb_config()
    target_table = args.table or cfg["table"]

    if args.build_indexes or args.optimize_indexes:
        try:
            db_obj = connect_lancedb(uri=args.uri, local_path=args.local_path)
            if not _table_exists(db_obj, target_table):
                print(
                    json.dumps(
                        {
                            "error": f"Table '{target_table}' chưa tồn tại",
                            "uri": args.local_path or args.uri or cfg["uri"],
                        },
                        ensure_ascii=False,
                    ),
                    file=sys.stderr,
                )
                return 1
            table = db_obj.open_table(target_table)
            if args.build_indexes:
                action = "build-indexes"
                index_result = ensure_lancedb_indexes(
                    table, vector_index_min_rows=args.vector_index_min_rows
                )
            else:
                action = "optimize-indexes"
                index_result = optimize_lancedb_indexes(table)
            print(
                json.dumps(
                    {"action": action, "table": target_table, **index_result},
                    ensure_ascii=False,
                    indent=2,
                )
            )
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 1

    if args.stats or not (args.build_indexes or args.optimize_indexes):
        stats = lancedb_stats(
            table_name=target_table, local_path=args.local_path, uri=args.uri
        )
        print(json.dumps(stats, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
