"""Logic nghiệp vụ Lớp 5 — Streamlit News RAG & Hybrid Search (LanceDB trên ADLS).

- Backend mặc định: LanceDB trên Azure ADLS Gen2 (``az://lakehouse/lancedb``),
  bảng ``vn_news_chunks`` gồm các chunk full-text + vector E5 384 chiều.
- Hỗ trợ 3 chế độ tìm kiếm: ``hybrid`` (Vector + BM25/RRF), ``vector``, ``fts`` (BM25).
- Vẫn giữ backend Qdrant Cloud như tùy chọn (``VECTOR_BACKEND=qdrant``).
- Nhúng câu hỏi E5 với tiền tố bắt buộc ``query:``.
- LLM qua OpenAI-compatible API của AMD Token Lab (fallback Gemini nếu chỉ có GEMINI_API_KEY).
- Prompt RAG strictly grounded, trích dẫn [1], [2] kèm tiêu đề + ngày đăng + đoạn trích.
"""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

logger = logging.getLogger("lakehouse.rag")

_THIS_FILE = Path(__file__).resolve()
# Trong repo: 04_consumption/streamlit_rag/rag_core.py -> repo root.
# Trong container standalone (mounted /app): fallback về thư mục chứa file.
try:
    REPO_ROOT = _THIS_FILE.parents[2]
except IndexError:  # pragma: no cover - layout container phẳng
    REPO_ROOT = _THIS_FILE.parent

DEFAULT_QDRANT_COLLECTION = "vn-news-lakehouse"
DEFAULT_VECTOR_BACKEND = "lancedb"
DEFAULT_LANCEDB_URI = "az://lakehouse/lancedb"
DEFAULT_LANCEDB_TABLE = "vn_news_chunks"
EMBEDDING_MODEL = "intfloat/multilingual-e5-small"
VECTOR_SIZE = 384
DEFAULT_TOP_K = 6
DEFAULT_SCORE_THRESHOLD = 0.35
DEFAULT_SEARCH_MODE = "hybrid"
SEARCH_MODE_LABELS: dict[str, str] = {
    "hybrid": "Hybrid (Vector + BM25)",
    "vector": "Vector (Ngữ nghĩa)",
    "fts": "Full-Text (BM25)",
}

# Danh sách model AMD Token Lab hỗ trợ cho dropdown (mặc định Qwen4-35B-A3B)
AMD_MODELS: tuple[str, ...] = (
    "Qwen4-35B-A3B",
    "DeepSeek-V4-Flash",
    "Qwen3.8-27B",
)
SUPPORTED_MODELS = AMD_MODELS
DEFAULT_LLM_MODEL = AMD_MODELS[0]

DEFAULT_AMD_BASE_URL = "https://api.tokenlab.amd.com/v1"
DEFAULT_GEMINI_BASE_URL = "https://generativelanguage.googleapis.com/v1beta/openai/"
DEFAULT_GEMINI_MODEL = "gemini-2.5-flash"

NO_CONTEXT_ANSWER = (
    "Tôi không tìm thấy thông tin phù hợp trong các bài báo hiện có."
)

EMPTY_LLM_ANSWER = (
    "Mô hình không trả về nội dung. Bạn thử hỏi lại hoặc chọn mô hình khác."
)

SYSTEM_PROMPT = (
    "Bạn là trợ lý tin tức tiếng Việt của Vietnam News AI Lakehouse.\n"
    "QUY TẮC BẮT BUỘC (strictly grounded):\n"
    "1. Chỉ được trả lời dựa trên thông tin có trong NGỮ CẢNH — các đoạn bài báo được truy xuất từ LanceDB.\n"
    "2. Tuyệt đối không bịa đặt, không suy đoán, không sử dụng kiến thức ngoài ngữ cảnh.\n"
    "3. Mỗi ý phải trích dẫn nguồn bằng [1], [2], ... tương ứng với số thứ tự bài báo trong ngữ cảnh, "
    "kèm tiêu đề và ngày đăng.\n"
    "4. Nếu ngữ cảnh không có thông tin phù hợp để trả lời, hãy nói rõ: "
    f'"{NO_CONTEXT_ANSWER}"\n'
    "5. Trả lời ngắn gọn, tối đa khoảng 150 từ, đi thẳng vào câu hỏi; không lặp lại câu hỏi hay kể lại từng bài.\n"
    "6. Chỉ viết bằng tiếng Việt. Tuyệt đối không dùng chữ Hán hay chèn từ tiếng Trung."
)

# Chữ Hán: các model Qwen đôi khi chèn vào câu trả lời tiếng Việt
_HAN_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]+")

# Chỉ kéo các cột giao diện cần; bỏ cột vector 384 chiều cho nhẹ đường truyền
_LANCEDB_RESULT_COLUMNS: tuple[str, ...] = (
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
)

_EMBEDDING_CACHE: dict[str, Any] = {}


def _load_env() -> None:
    """Nạp ``.env`` nếu có; biến môi trường sẵn có luôn được ưu tiên."""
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


def get_config() -> dict[str, str]:
    _load_env()
    container = (
        os.getenv("AZURE_STORAGE_CONTAINER", "lakehouse").strip() or "lakehouse"
    )
    lancedb_uri = (
        os.getenv("LANCEDB_URI", "").strip() or f"az://{container}/lancedb"
    )
    return {
        "vector_backend": (os.getenv("VECTOR_BACKEND", DEFAULT_VECTOR_BACKEND).strip().lower()
                           or DEFAULT_VECTOR_BACKEND),
        "lancedb_uri": lancedb_uri,
        "lancedb_table": (
            os.getenv("LANCEDB_TABLE", DEFAULT_LANCEDB_TABLE).strip()
            or DEFAULT_LANCEDB_TABLE
        ),
        "azure_storage_account": (
            os.getenv("AZURE_STORAGE_ACCOUNT")
            or os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
            or ""
        ).strip(),
        "azure_storage_container": container,
        "azure_storage_key": (
            os.getenv("AZURE_STORAGE_KEY")
            or os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
            or ""
        ).strip(),
        "qdrant_url": os.getenv("QDRANT_URL", "").strip(),
        "qdrant_api_key": os.getenv("QDRANT_API_KEY", "").strip(),
        "qdrant_collection": os.getenv(
            "QDRANT_COLLECTION", DEFAULT_QDRANT_COLLECTION
        ).strip()
        or DEFAULT_QDRANT_COLLECTION,
        "amd_api_key": os.getenv("AMD_API_KEY", "").strip(),
        "amd_base_url": os.getenv("AMD_BASE_URL", DEFAULT_AMD_BASE_URL).strip()
        or DEFAULT_AMD_BASE_URL,
        "amd_default_model": os.getenv(
            "AMD_DEFAULT_MODEL", DEFAULT_LLM_MODEL
        ).strip()
        or DEFAULT_LLM_MODEL,
        "gemini_api_key": os.getenv("GEMINI_API_KEY", "").strip(),
        "gemini_base_url": os.getenv(
            "GEMINI_BASE_URL", DEFAULT_GEMINI_BASE_URL
        ).strip()
        or DEFAULT_GEMINI_BASE_URL,
        "gemini_model": os.getenv("GEMINI_MODEL", DEFAULT_GEMINI_MODEL).strip()
        or DEFAULT_GEMINI_MODEL,
    }


# ---------------------------------------------------------------------------
# Qdrant + Embedding
# ---------------------------------------------------------------------------


def build_query_text(user_query: str) -> str:
    """Tiền tố bắt buộc ``query:`` cho E5 khi truy vấn."""
    return f"query: {str(user_query or '').strip()}"


def create_qdrant_client(url: str | None = None, api_key: str | None = None):
    from qdrant_client import QdrantClient

    cfg = get_config()
    target_url = url or cfg["qdrant_url"]
    target_key = api_key or cfg["qdrant_api_key"]
    if not target_url:
        raise RuntimeError("Thiếu QDRANT_URL trong .env/biến môi trường")
    return QdrantClient(url=target_url, api_key=target_key or None, timeout=60)


def get_embedding_model(model_name: str = EMBEDDING_MODEL, device: str | None = None):
    cache_key = f"{model_name}::{device or os.getenv('EMBEDDING_DEVICE', '')}"
    if cache_key not in _EMBEDDING_CACHE:
        from sentence_transformers import SentenceTransformer

        chosen_device = device or os.getenv("EMBEDDING_DEVICE", "").strip() or None
        kwargs = {"device": chosen_device} if chosen_device else {}
        logger.info("Đang tải model embedding %s", model_name)
        _EMBEDDING_CACHE[cache_key] = SentenceTransformer(model_name, **kwargs)
    return _EMBEDDING_CACHE[cache_key]


def embed_query(
    user_query: str,
    *,
    model: Any = None,
    model_name: str = EMBEDDING_MODEL,
) -> list[float]:
    """Nhúng câu hỏi với tiền tố ``query:`` (dùng model truyền vào nếu có)."""
    text = build_query_text(user_query)
    embedder = model if model is not None else get_embedding_model(model_name)
    encoded = embedder.encode(
        [text],
        normalize_embeddings=True,
        show_progress_bar=False,
    )
    vector = encoded[0]
    return vector.tolist() if hasattr(vector, "tolist") else list(vector)


def _normalize_date_bound(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text or text.lower() in {"tất cả", "all", "any"}:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValueError(f"Ngày không hợp lệ (cần YYYY-MM-DD): {value}") from exc


def _match_condition(key: str, value: Any):
    from qdrant_client import models

    if value is None:
        return None
    if isinstance(value, (list, tuple, set)):
        values = [str(v).strip() for v in value if str(v).strip()]
        if not values:
            return None
        if len(values) == 1:
            return models.FieldCondition(
                key=key, match=models.MatchValue(value=values[0])
            )
        return models.FieldCondition(key=key, match=models.MatchAny(any=values))
    text = str(value).strip()
    if not text or text.lower() in {"tất cả", "all"}:
        return None
    return models.FieldCondition(key=key, match=models.MatchValue(value=text))


def build_qdrant_filter(
    *,
    source: Any = None,
    category_name: Any = None,
    start_date: Any = None,
    end_date: Any = None,
    date_from: Any = None,
    date_to: Any = None,
):
    """Tạo ``models.Filter`` theo source, category_name và khoảng published_date."""
    from qdrant_client import models

    start = _normalize_date_bound(start_date if start_date is not None else date_from)
    end = _normalize_date_bound(end_date if end_date is not None else date_to)

    conditions: list[Any] = []
    source_condition = _match_condition("source", source)
    if source_condition is not None:
        conditions.append(source_condition)
    category_condition = _match_condition("category_name", category_name)
    if category_condition is not None:
        conditions.append(category_condition)
    if start is not None or end is not None:
        if start is None or end is None:
            raise ValueError(
                "Cần cung cấp cả start_date và end_date để lọc khoảng ngày."
            )
        if end < start:
            raise ValueError("end_date phải lớn hơn hoặc bằng start_date.")
        total_days = (end - start).days
        if total_days > 3660:
            raise ValueError("Khoảng ngày quá lớn (tối đa 3660 ngày).")
        # published_date là keyword index (YYYY-MM-DD) nên dùng MatchAny thay cho
        # DatetimeRange (DatetimeRange yêu cầu datetime index trên Qdrant).
        dates = [(start + timedelta(days=i)).isoformat() for i in range(total_days + 1)]
        conditions.append(
            models.FieldCondition(
                key="published_date",
                match=models.MatchAny(any=dates),
            )
        )
    if not conditions:
        return None
    return models.Filter(must=conditions)


def source_articles(
    client,
    query_vector: Sequence[float],
    *,
    collection_name: str | None = None,
    source: Any = None,
    category_name: Any = None,
    start_date: Any = None,
    end_date: Any = None,
    date_from: Any = None,
    date_to: Any = None,
    top_k: int = DEFAULT_TOP_K,
    score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
    query_filter: Any = None,
) -> list[dict[str, Any]]:
    """Truy vấn Qdrant Cloud và chuẩn hóa kết quả thành list dict gọn."""
    if collection_name is None:
        collection_name = get_config()["qdrant_collection"]
    qdrant_filter = (
        query_filter
        if query_filter is not None
        else build_qdrant_filter(
            source=source,
            category_name=category_name,
            start_date=start_date,
            end_date=end_date,
            date_from=date_from,
            date_to=date_to,
        )
    )
    kwargs: dict[str, Any] = {
        "collection_name": collection_name,
        "query": list(query_vector),
        "query_filter": qdrant_filter,
        "limit": max(1, int(top_k)),
        "with_payload": True,
        "with_vectors": False,
    }
    if score_threshold is not None:
        kwargs["score_threshold"] = float(score_threshold)

    if hasattr(client, "query_points"):
        response = client.query_points(**kwargs)
        points: Iterable[Any] = getattr(response, "points", response)
    else:  # tương thích qdrant-client cũ
        points = client.search(**kwargs)

    results: list[dict[str, Any]] = []
    for point in points:
        payload = dict(getattr(point, "payload", None) or {})
        score = getattr(point, "score", 0.0)
        results.append(
            {
                "id": str(getattr(point, "id", "")),
                "score": float(score) if score is not None else 0.0,
                "global_article_id": str(payload.get("global_article_id") or ""),
                "title": str(payload.get("title") or ""),
                "sapo": str(payload.get("sapo") or ""),
                "source": str(payload.get("source") or ""),
                "category_name": str(payload.get("category_name") or ""),
                "published_date": str(payload.get("published_date") or ""),
                "canonical_url": str(payload.get("canonical_url") or ""),
                "thumbnail_url": str(payload.get("thumbnail_url") or ""),
                "comment_total": int(payload.get("comment_total") or 0),
            }
        )
    return results


def semantic_search(
    query: str,
    *,
    backend: str | None = None,
    client=None,
    embedder: Any = None,
    model_name: str = EMBEDDING_MODEL,
    collection_name: str | None = None,
    table=None,
    table_name: str | None = None,
    db=None,
    local_path: str | Path | None = None,
    uri: str | None = None,
    config: Mapping[str, str] | None = None,
    search_mode: str = DEFAULT_SEARCH_MODE,
    source: Any = None,
    category_name: Any = None,
    start_date: Any = None,
    end_date: Any = None,
    date_from: Any = None,
    date_to: Any = None,
    top_k: int = DEFAULT_TOP_K,
    score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
) -> list[dict[str, Any]]:
    """Tìm kiếm mặc định LanceDB (hybrid/vector/fts); giữ nhánh Qdrant legacy."""
    cfg = dict(config) if config is not None else get_config()
    resolved_backend = (
        backend
        or ("qdrant" if client is not None else cfg.get("vector_backend"))
        or DEFAULT_VECTOR_BACKEND
    ).strip().lower()
    if resolved_backend == "qdrant":
        target_collection = collection_name or cfg["qdrant_collection"]
        target_client = client if client is not None else create_qdrant_client()
        query_vector = embed_query(query, model=embedder, model_name=model_name)
        return source_articles(
            target_client,
            query_vector,
            collection_name=target_collection,
            source=source,
            category_name=category_name,
            start_date=start_date,
            end_date=end_date,
            date_from=date_from,
            date_to=date_to,
            top_k=top_k,
            score_threshold=score_threshold,
        )
    return search_lancedb_chunks(
        query,
        table=table,
        table_name=table_name or collection_name,
        db=db,
        local_path=local_path,
        uri=uri,
        config=cfg,
        search_mode=search_mode,
        embedder=embedder,
        model_name=model_name,
        source=source,
        category_name=category_name,
        start_date=start_date,
        end_date=end_date,
        date_from=date_from,
        date_to=date_to,
        top_k=top_k,
        score_threshold=score_threshold,
    )


# ---------------------------------------------------------------------------
# LanceDB trên Azure ADLS Gen2 (backend mặc định) — Hybrid/Vector/FTS
# ---------------------------------------------------------------------------

_SAFE_FILTER_TEXT_RE = re.compile(r"^[\w\s\.\-&/,()'’]+$", re.UNICODE)
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SAFE_COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def connect_lancedb(
    local_path: str | Path | None = None,
    uri: str | None = None,
    *,
    db=None,
    config: Mapping[str, str] | None = None,
):
    """Kết nối LanceDB local hoặc Azure ADLS Gen2 ``az://<container>/lancedb``."""
    import lancedb

    if db is not None:
        return db
    if local_path is not None:
        return lancedb.connect(str(Path(local_path).expanduser()))
    cfg = dict(config) if config is not None else get_config()
    target_uri = str(uri or cfg.get("lancedb_uri") or DEFAULT_LANCEDB_URI).strip()
    storage_options: dict[str, str] | None = None
    if target_uri.startswith("az://"):
        account = str(cfg.get("azure_storage_account") or "").strip()
        account_key = str(cfg.get("azure_storage_key") or "").strip()
        if not account or not account_key:
            raise RuntimeError(
                "Thiếu AZURE_STORAGE_ACCOUNT/AZURE_STORAGE_KEY để kết nối LanceDB az://"
            )
        storage_options = {
            "account_name": account,
            "account_key": account_key,
        }
    return lancedb.connect(target_uri, storage_options=storage_options)


def _lancedb_table_exists(db_obj, table_name: str) -> bool:
    if hasattr(db_obj, "table_exists"):
        try:
            return bool(db_obj.table_exists([table_name]))
        except Exception:  # noqa: BLE001
            pass
    try:
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            return table_name in set(db_obj.table_names())
    except Exception:  # noqa: BLE001
        return False


def open_lancedb_table(
    table_name: str | None = None,
    *,
    db=None,
    local_path: str | Path | None = None,
    uri: str | None = None,
    config: Mapping[str, str] | None = None,
):
    cfg = dict(config) if config is not None else get_config()
    name = (
        table_name
        or cfg.get("lancedb_table")
        or DEFAULT_LANCEDB_TABLE
    )
    db_obj = (
        db
        if db is not None
        else connect_lancedb(local_path=local_path, uri=uri, config=cfg)
    )
    if not _lancedb_table_exists(db_obj, name):
        target_uri = (
            str(Path(local_path).expanduser())
            if local_path is not None
            else (uri or cfg.get("lancedb_uri") or DEFAULT_LANCEDB_URI)
        )
        raise RuntimeError(
            f"LanceDB table '{name}' chưa tồn tại tại {target_uri}. "
            "Hãy chạy backfill/notebook để tạo bảng vn_news_chunks."
        )
    return db_obj.open_table(name)


def escape_lancedb_literal(value: Any) -> str:
    """Validate + escape giá trị chuỗi cho SQL filter của LanceDB (chống injection)."""
    text = str(value or "").strip()
    if not text or text.lower() in {"tất cả", "all"}:
        return ""
    if len(text) > 200:
        raise ValueError("Giá trị lọc quá dài (tối đa 200 ký tự).")
    if "\x00" in text or "\n" in text or "\r" in text:
        raise ValueError("Giá trị lọc chứa ký tự điều khiển không hợp lệ.")
    if any(token in text for token in (";", "--", "/*", "*/")):
        raise ValueError("Giá trị lọc chứa chuỗi không hợp lệ.")
    if not _SAFE_FILTER_TEXT_RE.fullmatch(text):
        raise ValueError(f"Giá trị lọc chứa ký tự không hợp lệ: {text}")
    return text.replace("'", "''")


def validate_lancedb_date(value: Any) -> str:
    text = str(value or "").strip()
    if not _ISO_DATE_RE.fullmatch(text):
        raise ValueError(f"Ngày không hợp lệ (cần YYYY-MM-DD): {value}")
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError as exc:
        raise ValueError(f"Ngày không hợp lệ (cần YYYY-MM-DD): {value}") from exc


def build_lancedb_filter_sql(
    *,
    source: Any = None,
    category_name: Any = None,
    start_date: Any = None,
    end_date: Any = None,
    date_from: Any = None,
    date_to: Any = None,
) -> str | None:
    """Tạo WHERE expression an toàn cho LanceDB theo metadata (chống SQL injection)."""
    clauses: list[str] = []

    def _text_clause(field: str, value: Any) -> None:
        if value is None:
            return
        if isinstance(value, (list, tuple, set)):
            escaped_list = [
                escape_lancedb_literal(item)
                for item in value
                if escape_lancedb_literal(item)
            ]
            if not escaped_list:
                return
            if len(escaped_list) == 1:
                clauses.append(f"{field} = '{escaped_list[0]}'")
            else:
                joined = ", ".join(f"'{item}'" for item in escaped_list)
                clauses.append(f"{field} IN ({joined})")
            return
        escaped = escape_lancedb_literal(value)
        if escaped:
            clauses.append(f"{field} = '{escaped}'")

    _text_clause("source", source)
    _text_clause("category_name", category_name)
    start_value = start_date if start_date is not None else date_from
    end_value = end_date if end_date is not None else date_to
    if start_value is not None and str(start_value).strip():
        clauses.append(f"published_date >= '{validate_lancedb_date(start_value)}'")
    if end_value is not None and str(end_value).strip():
        clauses.append(f"published_date <= '{validate_lancedb_date(end_value)}'")
    return " AND ".join(clauses) if clauses else None


def _lancedb_select_column(table, column_name: str) -> list[Any]:
    total = int(table.count_rows())
    if total <= 0:
        return []
    arrow = (
        table.search()
        .select([column_name])
        .limit(total)
        .to_arrow()
    )
    return arrow.column(column_name).to_pylist()


def get_lancedb_facet_values(
    table,
    field_name: str,
    *,
    limit: int = 100,
) -> list[str]:
    if not _SAFE_COLUMN_RE.fullmatch(field_name or ""):
        raise ValueError(f"Tên cột facet không hợp lệ: {field_name}")
    try:
        values = _lancedb_select_column(table, field_name)
    except Exception:
        return []
    unique_values = sorted({str(value) for value in values if value})
    return unique_values[: max(1, int(limit))]


def _format_lancedb_result(
    row: Mapping[str, Any],
    *,
    search_mode: str,
) -> dict[str, Any]:
    distance = row.get("_distance")
    bm25 = row.get("_score")
    relevance = row.get("_relevance_score")
    if search_mode == "vector" and distance is not None:
        score = 1.0 - float(distance)
        score_type = "cosine"
    elif search_mode == "fts" and bm25 is not None:
        score = float(bm25)
        score_type = "bm25"
    elif relevance is not None:
        score = float(relevance)
        score_type = "relevance"
    elif distance is not None:
        score = 1.0 - float(distance)
        score_type = "cosine"
    elif bm25 is not None:
        score = float(bm25)
        score_type = "bm25"
    else:
        score = 0.0
        score_type = "score"
    return {
        "chunk_id": str(row.get("chunk_id") or ""),
        "global_article_id": str(row.get("global_article_id") or ""),
        "chunk_index": int(row.get("chunk_index") or 0),
        "chunk_text": str(row.get("chunk_text") or ""),
        "title": str(row.get("title") or ""),
        "sapo": str(row.get("sapo") or ""),
        "source": str(row.get("source") or ""),
        "category_name": str(row.get("category_name") or ""),
        "published_date": str(row.get("published_date") or ""),
        "canonical_url": str(row.get("canonical_url") or ""),
        "thumbnail_url": str(row.get("thumbnail_url") or ""),
        "comment_total": int(row.get("comment_total") or 0),
        "score": score,
        "score_type": score_type,
        "distance": float(distance) if distance is not None else None,
        "bm25_score": float(bm25) if bm25 is not None else None,
        "relevance_score": float(relevance) if relevance is not None else None,
        "search_mode": search_mode,
    }


def search_lancedb_chunks(
    query: str,
    *,
    table=None,
    table_name: str | None = None,
    db=None,
    local_path: str | Path | None = None,
    uri: str | None = None,
    config: Mapping[str, str] | None = None,
    search_mode: str = DEFAULT_SEARCH_MODE,
    embedder: Any = None,
    model_name: str = EMBEDDING_MODEL,
    source: Any = None,
    category_name: Any = None,
    start_date: Any = None,
    end_date: Any = None,
    date_from: Any = None,
    date_to: Any = None,
    top_k: int = DEFAULT_TOP_K,
    score_threshold: float | None = None,
) -> list[dict[str, Any]]:
    """Tìm kiếm LanceDB với 3 chế độ: hybrid (mặc định), vector, fts (BM25)."""
    mode = (search_mode or DEFAULT_SEARCH_MODE).strip().lower()
    if mode not in {"hybrid", "vector", "fts"}:
        raise ValueError(
            f"search_mode không hợp lệ: {search_mode}. Chọn hybrid|vector|fts"
        )
    raw_query = str(query or "").strip()
    if not raw_query:
        return []
    cfg = dict(config) if config is not None else get_config()
    target_table = (
        table
        if table is not None
        else open_lancedb_table(
            table_name=table_name,
            db=db,
            local_path=local_path,
            uri=uri,
            config=cfg,
        )
    )
    where_expr = build_lancedb_filter_sql(
        source=source,
        category_name=category_name,
        start_date=start_date,
        end_date=end_date,
        date_from=date_from,
        date_to=date_to,
    )
    query_vector = None
    if mode in {"hybrid", "vector"}:
        query_vector = embed_query(
            raw_query, model=embedder, model_name=model_name
        )

    if mode == "hybrid":
        builder = target_table.search(
            query_type="hybrid",
            vector_column_name="vector",
            fts_columns="chunk_text",
        )
        builder = builder.distance_type("cosine")
        builder = builder.vector(query_vector).text(raw_query)
    elif mode == "vector":
        builder = target_table.search(
            query_vector,
            query_type="vector",
            vector_column_name="vector",
        )
        builder = builder.distance_type("cosine")
    else:  # fts
        builder = target_table.search(
            raw_query,
            query_type="fts",
            fts_columns="chunk_text",
        )
    if where_expr:
        builder = builder.where(where_expr, prefilter=True)
    # Cột điểm phải nêu đích danh khi dùng select(); hybrid tự thêm _relevance_score
    score_columns = {"vector": ["_distance"], "fts": ["_score"]}.get(mode, [])
    builder = builder.select([*_LANCEDB_RESULT_COLUMNS, *score_columns])
    builder = builder.limit(max(1, int(top_k)))
    rows = builder.to_list()

    results: list[dict[str, Any]] = []
    for row in rows:
        item = _format_lancedb_result(row, search_mode=mode)
        if (
            mode == "vector"
            and score_threshold is not None
            and item["score"] < float(score_threshold)
        ):
            continue
        results.append(item)
    return results


def rag_query(
    question: str,
    *,
    llm_model: str | None = None,
    llm_client: Any = None,
    llm_settings: Mapping[str, str] | None = None,
    generate_answer: bool = True,
    **search_kwargs: Any,
) -> dict[str, Any]:
    """Chạy retrieval + LLM và đo latency từng chặng (retrieval_ms, llm_ms)."""
    started = time.perf_counter()
    chunks = search_lancedb_chunks(question, **search_kwargs)
    retrieval_ms = (time.perf_counter() - started) * 1000.0
    llm_ms = 0.0
    if not chunks:
        answer = NO_CONTEXT_ANSWER
    elif not generate_answer:
        answer = ""
    else:
        llm_started = time.perf_counter()
        answer = generate_rag_answer(
            question,
            chunks,
            model=llm_model,
            client=llm_client,
            settings=llm_settings,
        )
        llm_ms = (time.perf_counter() - llm_started) * 1000.0
    return {
        "answer": answer,
        "chunks": chunks,
        "retrieval_ms": retrieval_ms,
        "llm_ms": llm_ms,
    }


def _index_kind_lancedb(index_config) -> str:
    text = f"{getattr(index_config, 'index_type', '')} {getattr(index_config, 'type_url', '')}".upper()
    if "FTS" in text or "INVERTED" in text or "FULLTEXT" in text:
        return "fts"
    if any(token in text for token in ("IVF", "PQ", "HNSW", "VECTOR")):
        return "vector"
    return "other"


def get_lancedb_health(
    *,
    db=None,
    table_name: str | None = None,
    local_path: str | Path | None = None,
    uri: str | None = None,
    config: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Trạng thái bảng LanceDB vn_news_chunks cho Tab Demo Health Check."""
    cfg = dict(config) if config is not None else get_config()
    name = table_name or cfg.get("lancedb_table") or DEFAULT_LANCEDB_TABLE
    target_uri = (
        str(Path(local_path).expanduser().resolve())
        if local_path is not None
        else (uri or cfg.get("lancedb_uri") or DEFAULT_LANCEDB_URI)
    )
    base = {
        "backend": "lancedb",
        "uri": target_uri,
        "table": name,
    }
    try:
        db_obj = (
            db
            if db is not None
            else connect_lancedb(local_path=local_path, uri=uri, config=cfg)
        )
        exists_table = _lancedb_table_exists(db_obj, name)
    except Exception as exc:  # noqa: BLE001
        return {
            **base,
            "exists": False,
            "status": "error",
            "error": f"{type(exc).__name__}: {exc}",
            "total_chunks": 0,
            "unique_articles": 0,
            "fts_index": False,
            "vector_index": False,
            "indexes": [],
        }
    if not exists_table:
        return {
            **base,
            "exists": False,
            "status": "missing",
            "total_chunks": 0,
            "unique_articles": 0,
            "fts_index": False,
            "vector_index": False,
            "indexes": [],
        }
    table = db_obj.open_table(name)
    total_chunks = int(table.count_rows())
    try:
        gids = _lancedb_select_column(table, "global_article_id")
        unique_articles = len({str(g) for g in gids if g})
    except Exception:
        unique_articles = 0
    try:
        indexes = list(table.list_indices() or [])
    except Exception:
        indexes = []
    kinds = [_index_kind_lancedb(index) for index in indexes]
    index_names = sorted(
        {
            str(getattr(index, "columns", None)[0])
            if getattr(index, "columns", None)
            else str(getattr(index, "name", "index"))
            for index in indexes
        }
    )
    return {
        **base,
        "exists": True,
        "status": "green" if total_chunks > 0 else "empty",
        "total_chunks": total_chunks,
        "unique_articles": unique_articles,
        "avg_chunks_per_article": round(total_chunks / unique_articles, 2)
        if unique_articles
        else 0.0,
        "fts_index": "fts" in kinds,
        "vector_index": "vector" in kinds,
        "index_count": len(indexes),
        "indexes": index_names,
        "schema_columns": list(table.schema.names),
    }


# ---------------------------------------------------------------------------
# LLM (AMD Token Lab OpenAI-compatible + Gemini fallback)
# ---------------------------------------------------------------------------


def resolve_llm_settings(
    model: str | None = None,
    config: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Chọn nhà cung cấp LLM: AMD Token Lab ưu tiên, fallback Gemini."""
    cfg = dict(config) if config is not None else get_config()
    amd_api_key = str(cfg.get("amd_api_key") or "").strip()
    if amd_api_key:
        return {
            "provider": "amd",
            "api_key": amd_api_key,
            "base_url": str(cfg.get("amd_base_url") or DEFAULT_AMD_BASE_URL).strip(),
            "model": str(model or cfg.get("amd_default_model") or DEFAULT_LLM_MODEL).strip(),
        }
    gemini_api_key = str(cfg.get("gemini_api_key") or "").strip()
    if gemini_api_key:
        return {
            "provider": "gemini",
            "api_key": gemini_api_key,
            "base_url": str(
                cfg.get("gemini_base_url") or DEFAULT_GEMINI_BASE_URL
            ).strip(),
            "model": str(cfg.get("gemini_model") or DEFAULT_GEMINI_MODEL).strip(),
        }
    raise RuntimeError(
        "Thiếu AMD_API_KEY (và GEMINI_API_KEY fallback). Hãy cấu hình trong .env."
    )


def llm_provider_status(config: Mapping[str, str] | None = None) -> dict[str, Any]:
    cfg = dict(config) if config is not None else get_config()
    if str(cfg.get("amd_api_key") or "").strip():
        return {
            "provider": "amd",
            "label": f"AMD Token Lab ({cfg.get('amd_base_url')})",
            "configured": True,
        }
    if str(cfg.get("gemini_api_key") or "").strip():
        return {
            "provider": "gemini",
            "label": "Gemini fallback (OpenAI-compatible)",
            "configured": True,
        }
    return {
        "provider": "none",
        "label": "Chưa cấu hình AMD_API_KEY / GEMINI_API_KEY",
        "configured": False,
    }


def create_llm_client(settings: Mapping[str, str] | None = None):
    from openai import OpenAI

    resolved = dict(settings) if settings is not None else resolve_llm_settings()
    return OpenAI(
        api_key=resolved["api_key"],
        base_url=resolved["base_url"],
        timeout=60.0,
    )


def build_rag_messages(
    question: str,
    articles: Sequence[Mapping[str, Any]],
) -> list[dict[str, str]]:
    """Tạo messages OpenAI-compatible với prompt strictly grounded."""
    context_blocks: list[str] = []
    for idx, article in enumerate(articles, start=1):
        title = str(article.get("title") or "(Không có tiêu đề)")
        published_date = str(article.get("published_date") or "không rõ ngày đăng")
        source = str(article.get("source") or "không rõ nguồn")
        category = str(article.get("category_name") or "không rõ chuyên mục")
        chunk_text = str(article.get("chunk_text") or "")
        sapo = str(article.get("sapo") or "")
        excerpt = chunk_text or sapo
        excerpt_label = "Đoạn trích khớp nhất" if chunk_text else "Tóm tắt"
        url = str(article.get("canonical_url") or "")
        context_blocks.append(
            f"[{idx}] Tiêu đề: {title}\n"
            f"Ngày đăng: {published_date} | Nguồn: {source} | Chuyên mục: {category}\n"
            f"{excerpt_label}: {excerpt}\n"
            f"URL: {url}"
        )
    context_text = (
        "\n\n".join(context_blocks)
        if context_blocks
        else "(Không có bài báo nào trong ngữ cảnh)"
    )
    user_prompt = (
        "NGỮ CẢNH — các đoạn bài báo truy xuất từ LanceDB (Azure ADLS Gen2):\n"
        f"{context_text}\n\n"
        f"CÂU HỎI CỦA NGƯỜI DÙNG: {str(question or '').strip()}\n\n"
        "YÊU CẦU: Chỉ trả lời dựa trên ngữ cảnh trên. Trích dẫn [1], [2], ... kèm tiêu đề và ngày đăng. "
        f'Nếu ngữ cảnh không đủ thông tin, hãy nói rõ: "{NO_CONTEXT_ANSWER}"'
    )
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]


def find_foreign_han(answer: str, context: str = "") -> list[str]:
    """Các cụm chữ Hán trong câu trả lời mà bài báo gốc không hề có."""
    return [run for run in _HAN_RE.findall(answer or "") if run not in context]


def _remove_foreign_han(answer: str, context: str = "") -> str:
    cleaned = _HAN_RE.sub(
        lambda match: match.group(0) if match.group(0) in context else "", answer
    )
    cleaned = re.sub(r"[(（]\s*[)）]", "", cleaned)
    cleaned = re.sub(r"(?<=\S)[ \t]{2,}", " ", cleaned)
    return re.sub(r"[ \t]+([,.;:!?])", r"\1", cleaned).strip()


def generate_rag_answer(
    question: str,
    articles: Sequence[Mapping[str, Any]],
    *,
    model: str | None = None,
    client: Any = None,
    settings: Mapping[str, str] | None = None,
    temperature: float = 0.2,
    max_tokens: int = 900,
) -> str:
    """Gọi LLM sinh câu trả lời có căn cứ từ Top-K bài báo.

    Nếu câu trả lời lẫn chữ Hán không có trong bài gốc thì hỏi lại đúng một lần,
    vẫn còn thì bỏ các chữ đó đi.
    """
    if not articles:
        return NO_CONTEXT_ANSWER
    resolved = dict(settings) if settings is not None else resolve_llm_settings(model)
    target_client = client if client is not None else create_llm_client(resolved)
    messages = build_rag_messages(question, articles)
    target_model = resolved.get("model") or model or DEFAULT_LLM_MODEL
    # Qwen "suy nghĩ" trước khi trả lời, có lúc hết max_tokens mà chưa viết được chữ nào
    extra: dict[str, Any] = (
        {"extra_body": {"chat_template_kwargs": {"enable_thinking": False}}}
        if target_model.startswith("Qwen")
        else {}
    )

    def _ask(request_messages: list[dict[str, str]]) -> str:
        response = target_client.chat.completions.create(
            model=target_model,
            messages=request_messages,
            temperature=temperature,
            max_tokens=max_tokens,
            **extra,
        )
        try:
            return (response.choices[0].message.content or "").strip()
        except (AttributeError, IndexError, TypeError):
            return ""

    content = _ask(messages)
    context = messages[-1]["content"]
    foreign = find_foreign_han(content, context)
    if foreign:
        try:
            retry = _ask(
                [
                    *messages,
                    {"role": "assistant", "content": content},
                    {
                        "role": "user",
                        "content": (
                            "Câu trả lời trên lẫn chữ Hán: "
                            f"{', '.join(dict.fromkeys(foreign))}. "
                            "Hãy viết lại y nguyên nội dung và trích dẫn, "
                            "thay các chữ đó bằng từ tiếng Việt tương ứng."
                        ),
                    },
                ]
            )
        except Exception:  # noqa: BLE001 - lần gọi lại lỗi thì vẫn còn câu trả lời đầu
            retry = ""
        content = _remove_foreign_han(retry or content, context)
    return content or EMPTY_LLM_ANSWER


# ---------------------------------------------------------------------------
# Health check + facet cho UI
# ---------------------------------------------------------------------------


def get_collection_health(client, collection_name: str | None = None) -> dict[str, Any]:
    """Thông tin collection Qdrant cho tab Demo Health Check."""
    if collection_name is None:
        collection_name = get_config()["qdrant_collection"]
    info = client.get_collection(collection_name)
    config = getattr(info, "config", None)
    params = getattr(config, "params", None)
    vectors = getattr(params, "vectors", None)
    if isinstance(vectors, Mapping):
        vectors = vectors.get("") or next(iter(vectors.values()), None)
    status = getattr(info, "status", None)
    status_str = str(getattr(status, "value", status))
    distance = getattr(vectors, "distance", None)
    distance_str = str(getattr(distance, "value", distance))
    schema = getattr(info, "payload_schema", None) or {}
    try:
        indexes = sorted(schema.keys())
    except Exception:  # noqa: BLE001
        indexes = []
    quantization = getattr(config, "quantization_config", None)
    return {
        "collection": collection_name,
        "points_count": getattr(info, "points_count", None),
        "status": status_str,
        "vector_size": getattr(vectors, "size", None),
        "distance": distance_str,
        "on_disk": getattr(vectors, "on_disk", None),
        "quantization_config": (
            quantization.model_dump()
            if hasattr(quantization, "model_dump")
            else (quantization if quantization is None else str(quantization))
        ),
        "payload_indexes": indexes,
    }


def get_facet_values(
    client,
    field_name: str,
    *,
    collection_name: str | None = None,
    limit: int = 50,
) -> list[str]:
    """Lấy giá trị distinct từ payload index (source/category_name) cho sidebar."""
    if collection_name is None:
        collection_name = get_config()["qdrant_collection"]
    response = client.facet(
        collection_name=collection_name,
        key=field_name,
        limit=max(1, int(limit)),
    )
    hits = getattr(response, "hits", response) or []
    values: list[str] = []
    for hit in hits:
        value = getattr(hit, "value", None)
        if value is None and isinstance(hit, Mapping):
            value = hit.get("value")
        if value is not None:
            values.append(str(value))
    return sorted(dict.fromkeys(values))
