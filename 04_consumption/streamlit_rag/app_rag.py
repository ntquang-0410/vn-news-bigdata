"""Streamlit News RAG & Semantic Search — Lớp 5 (TV3).

Chạy:
    streamlit run 04_consumption/streamlit_rag/app_rag.py

Gồm 3 tab: Hỏi-Đáp Tin tức (RAG), Tìm kiếm Ngữ nghĩa và Trạng thái Hệ thống.
"""

from __future__ import annotations

import html
import json
import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rag_core import (  # noqa: E402
    AMD_MODELS,
    DEFAULT_LLM_MODEL,
    DEFAULT_SCORE_THRESHOLD,
    DEFAULT_TOP_K,
    NO_CONTEXT_ANSWER,
    create_qdrant_client,
    generate_rag_answer,
    get_collection_health,
    get_config,
    get_embedding_model,
    get_facet_values,
    llm_provider_status,
    semantic_search,
)

st.set_page_config(
    page_title="Vietnam News AI Lakehouse — News RAG",
    page_icon="📰",
    layout="wide",
    initial_sidebar_state="expanded",
)

CUSTOM_CSS = """
<style>
    .stApp { background: linear-gradient(180deg, #f8fafc 0%, #eef2ff 100%); }
    .news-card {
        display: flex; gap: 14px; align-items: flex-start;
        background: #ffffff; border: 1px solid #e2e8f0; border-radius: 14px;
        padding: 12px; margin: 8px 0 12px 0;
        box-shadow: 0 4px 14px rgba(15, 23, 42, 0.06);
    }
    .news-thumb {
        width: 132px; height: 88px; object-fit: cover; border-radius: 10px;
        flex-shrink: 0; background: #e2e8f0;
    }
    .news-thumb-placeholder {
        width: 132px; height: 88px; border-radius: 10px; flex-shrink: 0;
        display: flex; align-items: center; justify-content: center;
        background: #e2e8f0; font-size: 30px;
    }
    .news-body { min-width: 0; flex: 1; }
    .news-title {
        font-size: 1.02rem; font-weight: 700; color: #0f172a;
        line-height: 1.35; margin-bottom: 4px;
    }
    .news-title a { color: #0f172a; text-decoration: none; }
    .news-title a:hover { color: #2563eb; text-decoration: underline; }
    .news-meta { font-size: 0.82rem; color: #475569; margin-bottom: 4px; }
    .news-sapo { font-size: 0.88rem; color: #334155; line-height: 1.45; }
    .badge {
        display: inline-block; background: #eef2ff; color: #4338ca;
        border-radius: 999px; padding: 1px 8px; font-weight: 700; font-size: 0.78rem;
    }
    .badge-source { background: #ecfdf5; color: #047857; }
    .badge-cat { background: #fff7ed; color: #c2410c; }
    .score-chip {
        display: inline-block; background: #eff6ff; color: #1d4ed8;
        border-radius: 999px; padding: 1px 8px; font-size: 0.78rem; font-weight: 600;
    }
    .news-link { font-size: 0.84rem; color: #2563eb; text-decoration: none; font-weight: 600; }
    .news-link:hover { text-decoration: underline; }
    .hero-title { font-size: 2rem; font-weight: 800; color: #0f172a; margin-bottom: 0; }
    .hero-sub { color: #475569; margin-top: 0; margin-bottom: 1rem; }
</style>
"""
st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


@st.cache_resource(show_spinner=False)
def get_qdrant_client_cached():
    return create_qdrant_client()


@st.cache_resource(show_spinner="Đang tải model embedding E5...")
def get_embedding_model_cached():
    return get_embedding_model()


@st.cache_data(ttl=300, show_spinner=False)
def load_facet_options(collection_name: str) -> tuple[list[str], list[str]]:
    try:
        client = get_qdrant_client_cached()
        sources = get_facet_values(client, "source", collection_name=collection_name)
        categories = get_facet_values(
            client, "category_name", collection_name=collection_name
        )
        return ["Tất cả"] + sources, ["Tất cả"] + categories
    except Exception:
        return ["Tất cả"], ["Tất cả"]


@st.cache_data(ttl=15, show_spinner=False)
def load_health(collection_name: str) -> dict:
    return get_collection_health(
        get_qdrant_client_cached(), collection_name=collection_name
    )


def _safe_url(value) -> str:
    url = str(value or "").strip()
    return url if url.startswith(("http://", "https://")) else ""


def _esc(value) -> str:
    return html.escape(str(value or ""), quote=True)


def render_article_cards(articles: list[dict], *, show_score: bool = False) -> None:
    if not articles:
        return
    for index, article in enumerate(articles, start=1):
        title = _esc(article.get("title") or "(Không có tiêu đề)")
        source = _esc(article.get("source") or "Không rõ nguồn")
        category = _esc(article.get("category_name") or "Không rõ chuyên mục")
        published_date = _esc(article.get("published_date") or "Không rõ ngày")
        sapo = _esc(article.get("sapo") or "")
        comment_total = int(article.get("comment_total") or 0)
        canonical_url = _safe_url(article.get("canonical_url"))
        thumbnail_url = _safe_url(article.get("thumbnail_url"))
        score = article.get("score")

        if thumbnail_url:
            thumb_html = (
                f'<img class="news-thumb" src="{_esc(thumbnail_url)}" '
                'alt="thumbnail" loading="lazy" />'
            )
        else:
            thumb_html = '<div class="news-thumb-placeholder">📰</div>'

        title_html = (
            f'<a href="{_esc(canonical_url)}" target="_blank" rel="noopener">{title}</a>'
            if canonical_url
            else title
        )
        link_html = (
            f'<a class="news-link" href="{_esc(canonical_url)}" '
            'target="_blank" rel="noopener">Đọc bài gốc ↗</a>'
            if canonical_url
            else ""
        )
        score_html = ""
        if show_score and score is not None:
            score_html = (
                f'<span class="score-chip">Cosine similarity: {float(score):.4f}</span>'
            )
        sapo_html = f'<div class="news-sapo">{sapo}</div>' if sapo else ""
        card = f"""
        <div class="news-card">
            {thumb_html}
            <div class="news-body">
                <div class="news-title">{title_html}</div>
                <div class="news-meta">
                    <span class="badge">[{index}]</span>
                    <span class="badge badge-source">{source}</span>
                    <span class="badge badge-cat">{category}</span>
                    &nbsp;•&nbsp; {published_date}
                    &nbsp;•&nbsp; 💬 {comment_total} bình luận
                    &nbsp; {score_html}
                </div>
                {sapo_html}
                <div style="margin-top:4px;">{link_html}</div>
            </div>
        </div>
        """
        st.markdown(card, unsafe_allow_html=True)


def clear_chat() -> None:
    st.session_state["chat_history"] = []


# ---------------------------------------------------------------------------
# Header + sidebar
# ---------------------------------------------------------------------------

st.markdown(
    '<p class="hero-title">📰 Vietnam News AI Lakehouse</p>'
    '<p class="hero-sub">Hỏi-Đáp Tin tức (RAG strictly grounded) • Tìm kiếm Ngữ nghĩa Qdrant Cloud</p>',
    unsafe_allow_html=True,
)

cfg = get_config()
provider_status = llm_provider_status(cfg)

st.sidebar.header("⚙️ Cấu hình & Bộ lọc")

if provider_status["provider"] == "amd":
    st.sidebar.success(f"LLM: {provider_status['label']}")
elif provider_status["provider"] == "gemini":
    st.sidebar.warning(
        "AMD_API_KEY chưa cấu hình — đang dùng fallback Gemini."
    )
else:
    st.sidebar.error("Thiếu AMD_API_KEY / GEMINI_API_KEY trong .env")

default_model = cfg.get("amd_default_model") or DEFAULT_LLM_MODEL
if default_model not in AMD_MODELS:
    default_model = DEFAULT_LLM_MODEL
selected_model = st.sidebar.selectbox(
    "Model LLM (AMD Token Lab)",
    options=list(AMD_MODELS),
    index=list(AMD_MODELS).index(default_model),
    help="Mặc định Qwen4-35B-A3B; fallback DeepSeek-V4-Flash-0731, Qwen3.8-27B.",
)

collection_name = cfg.get("qdrant_collection") or "vn-news-lakehouse"
try:
    qdrant_client = get_qdrant_client_cached()
    embedding_model = get_embedding_model_cached()
except Exception as exc:  # noqa: BLE001
    st.error(f"Không khởi tạo được Qdrant/Embedding: {exc}")
    st.stop()

source_options, category_options = load_facet_options(collection_name)
selected_source = st.sidebar.selectbox("Đầu báo (source)", source_options)
selected_category = st.sidebar.selectbox(
    "Chuyên mục (category_name)", category_options
)

st.sidebar.markdown("**Khoảng ngày đăng (`published_date`)**")
col_from, col_to = st.sidebar.columns(2)
start_date = col_from.date_input("Từ ngày", value=None, key="filter_start_date")
end_date = col_to.date_input("Đến ngày", value=None, key="filter_end_date")
start_iso = start_date.isoformat() if start_date else None
end_iso = end_date.isoformat() if end_date else None
date_filter_complete = bool(start_date) == bool(end_date)
if not date_filter_complete:
    st.sidebar.caption("⚠️ Chọn cả 'Từ ngày' và 'Đến ngày' để áp dụng lọc khoảng ngày.")

top_k = st.sidebar.slider(
    "Số bài tham khảo (top_k)",
    min_value=1,
    max_value=20,
    value=DEFAULT_TOP_K,
)
score_threshold = st.sidebar.slider(
    "Ngưỡng tương đồng (Cosine ≥)",
    min_value=0.0,
    max_value=1.0,
    value=DEFAULT_SCORE_THRESHOLD,
    step=0.01,
)
st.sidebar.caption(f"Qdrant collection: `{collection_name}`")
if st.sidebar.button("🗑️ Xoá hội thoại"):
    clear_chat()
    st.rerun()

filter_kwargs = {
    "source": None if selected_source == "Tất cả" else selected_source,
    "category_name": None if selected_category == "Tất cả" else selected_category,
    "start_date": start_iso if date_filter_complete else None,
    "end_date": end_iso if date_filter_complete else None,
}

# ---------------------------------------------------------------------------
# 3 Tabs
# ---------------------------------------------------------------------------

tab_rag, tab_search, tab_health = st.tabs(
    [
        "💬 Hỏi-Đáp Tin tức (RAG)",
        "🔎 Tìm kiếm Ngữ nghĩa",
        "🩺 Trạng thái Hệ thống",
    ]
)

with tab_rag:
    st.subheader("💬 Hỏi-Đáp Tin tức (News RAG Chatbot)")
    st.caption(
        "Câu trả lời chỉ dựa trên Top-K bài báo truy xuất từ Qdrant Cloud, "
        "trích dẫn [1], [2] kèm tiêu đề và ngày đăng."
    )
    if "chat_history" not in st.session_state:
        st.session_state["chat_history"] = []

    for message in st.session_state["chat_history"]:
        role = message.get("role", "assistant")
        avatar = "🧑‍💻" if role == "user" else "🤖"
        with st.chat_message(role, avatar=avatar):
            st.markdown(message.get("content", ""))
            if message.get("sources"):
                st.markdown("**Nguồn trích dẫn:**")
                render_article_cards(message["sources"], show_score=True)

    prompt = st.chat_input("Hỏi về tin tức hôm nay... (ví dụ: KPI giáo viên TP HCM)")
    if prompt:
        st.session_state["chat_history"].append({"role": "user", "content": prompt})
        with st.chat_message("user", avatar="🧑‍💻"):
            st.markdown(prompt)
        with st.chat_message("assistant", avatar="🤖"):
            with st.spinner(
                "Đang tìm bài viết liên quan trên Qdrant Cloud & gọi LLM..."
            ):
                try:
                    articles = semantic_search(
                        prompt,
                        client=qdrant_client,
                        embedder=embedding_model,
                        collection_name=collection_name,
                        top_k=int(top_k),
                        score_threshold=float(score_threshold),
                        **filter_kwargs,
                    )
                    if not articles:
                        answer = NO_CONTEXT_ANSWER
                        articles = []
                    else:
                        answer = generate_rag_answer(
                            prompt,
                            articles,
                            model=selected_model,
                        )
                    st.markdown(answer)
                    if articles:
                        st.markdown("**Nguồn trích dẫn:**")
                        render_article_cards(articles, show_score=True)
                    st.session_state["chat_history"].append(
                        {
                            "role": "assistant",
                            "content": answer,
                            "sources": articles,
                        }
                    )
                except Exception as exc:  # noqa: BLE001
                    st.error(f"Lỗi truy vấn/RAG: {exc}")

with tab_search:
    st.subheader("🔎 Tìm kiếm Ngữ nghĩa (Hybrid Semantic Search)")
    st.caption(
        "Tìm kiếm nhanh không gọi LLM: nhúng truy vấn với tiền tố `query:` bằng E5 "
        "và xếp hạng theo Cosine Similarity trên Qdrant Cloud."
    )
    with st.form("semantic_search_form"):
        search_query = st.text_input(
            "Nhập truy vấn tìm kiếm ngữ nghĩa",
            placeholder="Ví dụ: học sinh TP HCM đánh giá giáo viên bằng KPI",
        )
        search_submitted = st.form_submit_button("Tìm kiếm")
    if search_submitted:
        if not search_query.strip():
            st.warning("Hãy nhập câu truy vấn.")
        else:
            try:
                results = semantic_search(
                    search_query,
                    client=qdrant_client,
                    embedder=embedding_model,
                    collection_name=collection_name,
                    top_k=int(top_k),
                    score_threshold=float(score_threshold),
                    **filter_kwargs,
                )
                if not results:
                    st.info(
                        "Không tìm thấy bài viết đạt ngưỡng tương đồng. "
                        "Hãy thử giảm ngưỡng hoặc mở rộng bộ lọc."
                    )
                else:
                    st.success(f"Tìm thấy {len(results)} bài viết phù hợp.")
                    render_article_cards(results, show_score=True)
            except Exception as exc:  # noqa: BLE001
                st.error(f"Lỗi tìm kiếm ngữ nghĩa: {exc}")

with tab_health:
    st.subheader("🩺 Trạng thái Hệ thống (Demo Health Check)")
    st.caption(
        "Kiểm tra nhanh Qdrant Cloud trước giờ bảo vệ: tổng số điểm, trạng thái, kích thước vector."
    )
    if st.button("🔄 Làm mới trạng thái"):
        load_health.clear()
        st.rerun()
    try:
        health = load_health(collection_name)
        points_count = health.get("points_count")
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Collection", health.get("collection", collection_name))
        col2.metric(
            "Points",
            f"{int(points_count):,}" if isinstance(points_count, int) else str(points_count),
        )
        col3.metric("Vector size", health.get("vector_size") or "-")
        col4.metric("Status", str(health.get("status", "-")).upper())
        status_lower = str(health.get("status", "")).lower()
        if status_lower == "green":
            st.success("✅ Qdrant collection đang ở trạng thái GREEN — sẵn sàng demo.")
        else:
            st.warning(f"Trạng thái collection: {health.get('status')}")
        safe_health = json.loads(json.dumps(health, default=str))
        st.json(safe_health, expanded=False)
    except Exception as exc:  # noqa: BLE001
        st.error(f"Không đọc được trạng thái Qdrant: {exc}")
