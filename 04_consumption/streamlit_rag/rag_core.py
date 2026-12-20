"""Logic nghiệp vụ Lớp 5 — Streamlit News RAG & Semantic Search.

Tách khỏi giao diện Streamlit để dễ unit test:
- Kết nối Qdrant Cloud (collection mặc định ``vn-news-lakehouse``).
- Nhúng câu hỏi bằng ``intfloat/multilingual-e5-small`` với tiền tố bắt buộc ``query:``.
- Payload filter theo ``source``, ``category_name`` và khoảng ``published_date``.
- LLM qua OpenAI-compatible API của AMD Token Lab (fallback Gemini nếu chỉ có GEMINI_API_KEY).
- Prompt RAG strictly grounded, trích dẫn [1], [2] kèm tiêu đề + ngày đăng.
"""

from __future__ import annotations

import logging
import os
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

logger = logging.getLogger("lakehouse.rag")

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_QDRANT_COLLECTION = "vn-news-lakehouse"
EMBEDDING_MODEL = "intfloat/multilingual-e5-small"
VECTOR_SIZE = 384
DEFAULT_TOP_K = 5
DEFAULT_SCORE_THRESHOLD = 0.35

# Danh sách model AMD Token Lab hỗ trợ cho dropdown (mặc định Qwen4-35B-A3B)
AMD_MODELS: tuple[str, ...] = (
    "Qwen4-35B-A3B",
    "DeepSeek-V4-Flash-0731",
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

SYSTEM_PROMPT = (
    "Bạn là trợ lý tin tức tiếng Việt của Vietnam News AI Lakehouse.\n"
    "QUY TẮC BẮT BUỘC (strictly grounded):\n"
    "1. Chỉ được trả lời dựa trên thông tin có trong NGỮ CẢNH — các bài báo được truy xuất từ Qdrant Cloud.\n"
    "2. Tuyệt đối không bịa đặt, không suy đoán, không sử dụng kiến thức ngoài ngữ cảnh.\n"
    "3. Mỗi ý phải trích dẫn nguồn bằng [1], [2], ... tương ứng với số thứ tự bài báo trong ngữ cảnh, "
    "kèm tiêu đề và ngày đăng.\n"
    "4. Nếu ngữ cảnh không có thông tin phù hợp để trả lời, hãy nói rõ: "
    f'"{NO_CONTEXT_ANSWER}"\n'
    "5. Trả lời ngắn gọn, rõ ràng bằng tiếng Việt."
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
    return {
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
    client=None,
    embedder: Any = None,
    model_name: str = EMBEDDING_MODEL,
    collection_name: str | None = None,
    source: Any = None,
    category_name: Any = None,
    start_date: Any = None,
    end_date: Any = None,
    date_from: Any = None,
    date_to: Any = None,
    top_k: int = DEFAULT_TOP_K,
    score_threshold: float | None = DEFAULT_SCORE_THRESHOLD,
) -> list[dict[str, Any]]:
    """Nhúng ``query: ...`` và tìm kiếm ngữ nghĩa trên Qdrant Cloud."""
    target_collection = collection_name or get_config()["qdrant_collection"]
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
        sapo = str(article.get("sapo") or "")
        url = str(article.get("canonical_url") or "")
        context_blocks.append(
            f"[{idx}] Tiêu đề: {title}\n"
            f"Ngày đăng: {published_date} | Nguồn: {source} | Chuyên mục: {category}\n"
            f"Tóm tắt: {sapo}\n"
            f"URL: {url}"
        )
    context_text = (
        "\n\n".join(context_blocks)
        if context_blocks
        else "(Không có bài báo nào trong ngữ cảnh)"
    )
    user_prompt = (
        "NGỮ CẢNH — các bài báo truy xuất từ Qdrant Cloud:\n"
        f"{context_text}\n\n"
        f"CÂU HỎI CỦA NGƯỜI DÙNG: {str(question or '').strip()}\n\n"
        "YÊU CẦU: Chỉ trả lời dựa trên ngữ cảnh trên. Trích dẫn [1], [2], ... kèm tiêu đề và ngày đăng. "
        f'Nếu ngữ cảnh không đủ thông tin, hãy nói rõ: "{NO_CONTEXT_ANSWER}"'
    )
    return [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]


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
    """Gọi LLM sinh câu trả lời có căn cứ từ Top-K bài báo Qdrant."""
    if not articles:
        return NO_CONTEXT_ANSWER
    resolved = dict(settings) if settings is not None else resolve_llm_settings(model)
    target_client = client if client is not None else create_llm_client(resolved)
    messages = build_rag_messages(question, articles)
    response = target_client.chat.completions.create(
        model=resolved.get("model") or model or DEFAULT_LLM_MODEL,
        messages=messages,
        temperature=temperature,
        max_tokens=max_tokens,
    )
    try:
        content = response.choices[0].message.content or ""
    except (AttributeError, IndexError, TypeError):
        content = ""
    content = content.strip()
    return content or NO_CONTEXT_ANSWER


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
