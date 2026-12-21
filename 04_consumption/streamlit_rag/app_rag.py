"""Streamlit News RAG & Semantic Search — Lớp 5 (TV3).

Chạy:
    streamlit run 04_consumption/streamlit_rag/app_rag.py

Giao diện hiện đại, tự thích ứng Light/Dark bằng CSS variables của Streamlit
(var(--background-color), var(--secondary-background-color), var(--text-color)).
Gồm 3 tab: Hỏi-Đáp Tin tức (RAG), Tìm kiếm Ngữ nghĩa và Trạng thái Hệ thống.
"""

from __future__ import annotations

import html
import json
import sys
import time
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rag_core import (  # noqa: E402
    AMD_MODELS,
    DEFAULT_LLM_MODEL,
    DEFAULT_SCORE_THRESHOLD,
    DEFAULT_SEARCH_MODE,
    DEFAULT_TOP_K,
    NO_CONTEXT_ANSWER,
    SEARCH_MODE_LABELS,
    create_qdrant_client,
    generate_rag_answer,
    get_collection_health,
    get_config,
    get_embedding_model,
    get_facet_values,
    get_lancedb_facet_values,
    get_lancedb_health,
    llm_provider_status,
    open_lancedb_table,
    rag_query,
    search_lancedb_chunks,
    semantic_search,
)

st.set_page_config(
    page_title="Vietnam News AI Lakehouse — News RAG",
    page_icon="📰",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ---------------------------------------------------------------------------
# Design system: CSS variables thích ứng Light/Dark, không hardcode màu nền/chữ
# ---------------------------------------------------------------------------
CUSTOM_CSS = """
<style>
    :root {
        /* Brand tech palette */
        --ui-primary: #6366F1;
        --ui-primary-strong: #4F46E5;
        --ui-cyan: #06B6D4;
        --ui-emerald: #10B981;
        --ui-amber: #F59E0B;
        --ui-sky: #0EA5E9;
        --ui-danger: #EF4444;
        --ui-on-accent: #F8FAFC;

        /* Theme-aware surface/text/border (ưu tiên biến chuẩn của Streamlit) */
        --ui-bg: var(--background-color, transparent);
        --ui-surface: var(--secondary-background-color, rgba(128, 128, 128, 0.08));
        --ui-text: var(--text-color, currentColor);
        --ui-border: rgba(128, 128, 128, 0.22);
        --ui-border-soft: rgba(128, 128, 128, 0.16);
        --ui-border-primary: rgba(99, 102, 241, 0.45);
        --ui-border-emerald: rgba(16, 185, 129, 0.42);
        --ui-border-amber: rgba(245, 158, 11, 0.45);
        --ui-border-sky: rgba(14, 165, 233, 0.45);
        --ui-tint-primary: rgba(99, 102, 241, 0.12);
        --ui-tint-emerald: rgba(16, 185, 129, 0.12);
        --ui-tint-amber: rgba(245, 158, 11, 0.14);
        --ui-tint-sky: rgba(14, 165, 233, 0.13);
        --ui-shadow-card: 0 4px 18px rgba(99, 102, 241, 0.06);
        --ui-shadow-hover: 0 12px 28px rgba(99, 102, 241, 0.16);

        /* Fallback text màu semantic; được pha với var(--text-color) bên dưới */
        --ui-emerald-ink: var(--ui-text);
        --ui-amber-ink: var(--ui-text);
        --ui-sky-ink: var(--ui-text);
        --ui-primary-ink: var(--ui-text);
    }

    @supports (color: color-mix(in srgb, #6366F1, #06B6D4)) {
        :root {
            --ui-emerald-ink: color-mix(in srgb, #10B981 68%, var(--text-color, currentColor));
            --ui-amber-ink: color-mix(in srgb, #F59E0B 68%, var(--text-color, currentColor));
            --ui-sky-ink: color-mix(in srgb, #0EA5E9 68%, var(--text-color, currentColor));
            --ui-primary-ink: color-mix(in srgb, #6366F1 68%, var(--text-color, currentColor));
        }
    }

    /* Nền app + gradient tech nhẹ, thích ứng cả sáng/tối */
    .stApp {
        background:
            radial-gradient(1100px 520px at 8% -12%, rgba(99, 102, 241, 0.12), transparent 62%),
            radial-gradient(900px 460px at 100% 0%, rgba(6, 182, 212, 0.10), transparent 58%),
            var(--background-color);
        color: var(--text-color);
    }

    .block-container {
        max-width: 1180px;
        padding-top: 2rem;
        padding-bottom: 5rem;
    }

    [data-testid="stSidebar"] {
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.06));
        border-right: 1px solid var(--ui-border);
    }

    [data-testid="stSidebar"] .block-container {
        padding-top: 1.2rem;
    }

    /* ---------------- Hero header ---------------- */
    .hero-shell {
        padding: 0.4rem 0 0.8rem;
    }

    .hero-eyebrow {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 5px 12px;
        border-radius: 999px;
        font-size: 0.75rem;
        font-weight: 700;
        letter-spacing: 0.02em;
        color: var(--ui-text);
        background: var(--ui-tint-primary);
        border: 1px solid var(--ui-border-primary);
        backdrop-filter: blur(8px);
    }

    .hero-title {
        font-size: clamp(2rem, 3.6vw, 2.85rem);
        font-weight: 850;
        letter-spacing: -0.035em;
        line-height: 1.08;
        margin: 0.65rem 0 0.35rem;
        background: linear-gradient(92deg, #6366F1 0%, #818CF8 42%, #06B6D4 100%);
        -webkit-background-clip: text;
        background-clip: text;
        color: transparent;
        -webkit-text-fill-color: transparent;
    }

    .hero-sub {
        margin: 0;
        color: var(--text-color);
        opacity: 0.72;
        font-size: 0.98rem;
        line-height: 1.5;
    }

    /* ---------------- Status dot + badges ---------------- */
    .status-dot {
        display: inline-block;
        width: 8px;
        height: 8px;
        border-radius: 50%;
        flex-shrink: 0;
    }

    .status-dot-green {
        background: #10B981;
        box-shadow: 0 0 0 3px rgba(16, 185, 129, 0.18);
    }

    .status-dot-amber {
        background: #F59E0B;
        box-shadow: 0 0 0 3px rgba(245, 158, 11, 0.18);
    }

    .status-dot-red {
        background: #EF4444;
        box-shadow: 0 0 0 3px rgba(239, 68, 68, 0.18);
    }

    .status-dot-cyan {
        background: #06B6D4;
        box-shadow: 0 0 0 3px rgba(6, 182, 212, 0.18);
    }

    .llm-badge {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        padding: 6px 11px;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 750;
        color: var(--ui-text);
        background: var(--ui-surface);
        border: 1px solid var(--ui-border-emerald);
        margin: 0.25rem 0 0.35rem;
    }

    .llm-badge-warn {
        border-color: var(--ui-border-amber);
    }

    .llm-badge-error {
        border-color: rgba(239, 68, 68, 0.45);
    }

    /* ---------------- Sidebar ---------------- */
    .sidebar-brand {
        display: flex;
        align-items: center;
        gap: 10px;
        padding: 6px 0 2px;
    }

    .sidebar-brand-icon {
        display: inline-flex;
        align-items: center;
        justify-content: center;
        width: 36px;
        height: 36px;
        border-radius: 12px;
        font-size: 1.1rem;
        background: linear-gradient(135deg, rgba(99, 102, 241, 0.20), rgba(6, 182, 212, 0.16));
        border: 1px solid var(--ui-border-primary);
    }

    .sidebar-brand-title {
        font-size: 1.02rem;
        font-weight: 800;
        color: var(--ui-text);
        line-height: 1.15;
    }

    .sidebar-brand-sub {
        font-size: 0.72rem;
        color: var(--ui-text);
        opacity: 0.62;
        letter-spacing: 0.04em;
        text-transform: uppercase;
    }

    .sidebar-section-label {
        font-size: 0.69rem;
        font-weight: 800;
        letter-spacing: 0.1em;
        text-transform: uppercase;
        color: var(--ui-text);
        opacity: 0.60;
        margin: 0.95rem 0 0.25rem;
    }

    .sidebar-divider {
        height: 1px;
        background: var(--ui-border-soft);
        margin: 0.75rem 0 0.15rem;
    }

    /* ---------------- Tabs dạng pill ---------------- */
    .stTabs [data-baseweb="tab-list"] {
        gap: 0.5rem;
        border-bottom: 1px solid var(--ui-border);
        padding-bottom: 0.45rem;
    }

    .stTabs [data-baseweb="tab"] {
        height: auto;
        padding: 0.55rem 0.95rem;
        border-radius: 999px;
        border: 1px solid transparent;
        color: var(--text-color);
        opacity: 0.72;
        background: transparent;
        transition: background 0.18s ease, border-color 0.18s ease, opacity 0.18s ease, box-shadow 0.18s ease;
    }

    .stTabs [data-baseweb="tab"]:hover {
        opacity: 1;
        background: rgba(99, 102, 241, 0.08);
        border-color: rgba(99, 102, 241, 0.22);
    }

    .stTabs [aria-selected="true"] {
        opacity: 1;
        color: var(--text-color);
        border-color: var(--ui-border-primary);
        background: linear-gradient(135deg, rgba(99, 102, 241, 0.18), rgba(6, 182, 212, 0.12));
        box-shadow: 0 4px 16px rgba(99, 102, 241, 0.14);
    }

    .stTabs [data-baseweb="tab-highlight"] {
        height: 2px;
        background: linear-gradient(90deg, #6366F1, #06B6D4);
        border-radius: 999px;
    }

    .stTabs [data-baseweb="tab-border"] {
        background: transparent;
    }

    /* ---------------- Chat messages ---------------- */
    [data-testid="stChatMessage"] {
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.08));
        border: 1px solid rgba(128, 128, 128, 0.2);
        border-radius: 16px;
        padding: 12px 14px;
        margin-bottom: 10px;
    }

    [data-testid="stChatMessage"]:has([data-testid="chatAvatarIcon-user"]) {
        border-color: var(--ui-border-primary);
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.08));
        background: color-mix(in srgb, #6366F1 9%, var(--secondary-background-color, rgba(128, 128, 128, 0.08)));
    }

    [data-testid="stChatMessage"] p,
    [data-testid="stChatMessage"] li {
        color: var(--text-color);
    }

    /* ---------------- Citation cards ---------------- */
    .citation-card {
        display: flex;
        gap: 14px;
        align-items: stretch;
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.08));
        border: 1px solid rgba(128, 128, 128, 0.2);
        border-radius: 16px;
        padding: 12px;
        margin: 10px 0;
        box-shadow: var(--ui-shadow-card);
        transition: transform 0.18s ease, border-color 0.18s ease, box-shadow 0.18s ease;
    }

    .citation-card:hover {
        transform: translateY(-2px);
        border-color: var(--ui-border-primary);
        box-shadow: var(--ui-shadow-hover);
    }

    .citation-media {
        flex: 0 0 176px;
        width: 176px;
        aspect-ratio: 16 / 9;
        border-radius: 8px;
        overflow: hidden;
        border: 1px solid var(--ui-border-soft);
        background: rgba(128, 128, 128, 0.12);
    }

    .citation-media img {
        width: 100%;
        height: 100%;
        object-fit: cover;
        display: block;
    }

    .citation-media-placeholder {
        width: 100%;
        height: 100%;
        display: flex;
        align-items: center;
        justify-content: center;
        font-size: 1.8rem;
        background: linear-gradient(135deg, rgba(99, 102, 241, 0.16), rgba(6, 182, 212, 0.14));
    }

    .citation-body {
        min-width: 0;
        flex: 1;
        display: flex;
        flex-direction: column;
        gap: 6px;
    }

    .citation-title {
        font-size: 1.01rem;
        font-weight: 760;
        line-height: 1.38;
        color: var(--text-color);
    }

    .citation-title a {
        color: var(--text-color);
        text-decoration: none;
    }

    .citation-title a:hover {
        color: var(--primary-color, #6366F1);
        text-decoration: underline;
    }

    .citation-sapo {
        font-size: 0.88rem;
        line-height: 1.5;
        color: var(--text-color);
        opacity: 0.76;
    }

    .citation-footer {
        display: flex;
        flex-wrap: wrap;
        gap: 10px;
        align-items: center;
        margin-top: 2px;
    }

    .citation-link {
        display: inline-flex;
        align-items: center;
        gap: 4px;
        font-size: 0.82rem;
        font-weight: 700;
        color: var(--primary-color, #6366F1);
        text-decoration: none;
    }

    .citation-link:hover {
        text-decoration: underline;
    }

    /* ---------------- Pill badges ---------------- */
    .pill-row {
        display: flex;
        flex-wrap: wrap;
        gap: 6px;
        align-items: center;
    }

    .pill-row-center {
        justify-content: center;
        margin-top: 10px;
    }

    .pill {
        display: inline-flex;
        align-items: center;
        gap: 5px;
        padding: 2px 9px;
        border-radius: 999px;
        font-size: 0.74rem;
        font-weight: 700;
        letter-spacing: 0.01em;
        color: var(--ui-text);
        border: 1px solid var(--ui-border-soft);
        background: rgba(128, 128, 128, 0.10);
        backdrop-filter: blur(6px);
    }

    .pill-index {
        background: rgba(99, 102, 241, 0.14);
        border-color: var(--ui-border-primary);
        color: var(--ui-primary-ink);
    }

    .pill-source {
        background: rgba(16, 185, 129, 0.13);
        border-color: var(--ui-border-emerald);
        color: var(--ui-emerald-ink);
    }

    .pill-category {
        background: rgba(245, 158, 11, 0.14);
        border-color: var(--ui-border-amber);
        color: var(--ui-amber-ink);
    }

    .pill-score {
        background: rgba(14, 165, 233, 0.14);
        border-color: var(--ui-border-sky);
        color: var(--ui-sky-ink);
    }

    .pill-neutral {
        background: rgba(128, 128, 128, 0.10);
        border-color: var(--ui-border);
        color: var(--ui-text);
        opacity: 0.88;
    }

    /* ---------------- Empty state ---------------- */
    .empty-state {
        text-align: center;
        padding: 2.2rem 1.5rem;
        margin: 0.8rem 0 1rem;
        border-radius: 20px;
        border: 1px dashed var(--ui-border-primary);
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.06));
    }

    .empty-icon {
        font-size: 1.8rem;
        margin-bottom: 0.35rem;
    }

    .empty-title {
        font-size: 1.12rem;
        font-weight: 800;
        color: var(--text-color);
        margin-bottom: 0.3rem;
    }

    .empty-desc {
        font-size: 0.9rem;
        color: var(--text-color);
        opacity: 0.72;
        line-height: 1.5;
    }

    /* ---------------- Semantic search form ---------------- */
    div[data-testid="stForm"] {
        border: 1px solid var(--ui-border);
        border-radius: 18px;
        padding: 16px 18px;
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.06));
        box-shadow: var(--ui-shadow-card);
    }

    button[kind="primary"] {
        background: linear-gradient(135deg, #4F46E5 0%, #6366F1 62%, #06B6D4 135%);
        color: var(--ui-on-accent);
        border: 1px solid rgba(99, 102, 241, 0.65);
        border-radius: 12px;
        font-weight: 750;
        box-shadow: 0 8px 20px rgba(99, 102, 241, 0.24);
        transition: transform 0.15s ease, box-shadow 0.15s ease, filter 0.15s ease;
    }

    button[kind="primary"]:hover {
        transform: translateY(-1px);
        box-shadow: 0 10px 24px rgba(99, 102, 241, 0.30);
        filter: saturate(1.08);
    }

    button[kind="primary"]:focus-visible {
        outline: 2px solid #06B6D4;
        outline-offset: 2px;
    }

    /* ---------------- KPI cards (Health Check) ---------------- */
    .kpi-grid {
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 12px;
        margin: 12px 0 16px;
    }

    .kpi-card {
        background: var(--secondary-background-color, rgba(128, 128, 128, 0.08));
        border: 1px solid rgba(128, 128, 128, 0.2);
        border-radius: 16px;
        padding: 14px 16px;
        box-shadow: var(--ui-shadow-card);
    }

    .kpi-label {
        font-size: 0.70rem;
        font-weight: 800;
        letter-spacing: 0.09em;
        text-transform: uppercase;
        color: var(--text-color);
        opacity: 0.60;
        margin-bottom: 4px;
    }

    .kpi-value {
        display: flex;
        align-items: center;
        gap: 6px;
        font-size: 1.38rem;
        font-weight: 820;
        line-height: 1.2;
        color: var(--text-color);
        word-break: break-word;
    }

    .kpi-value-green {
        color: var(--ui-emerald-ink);
    }

    .kpi-value-amber {
        color: var(--ui-amber-ink);
    }

    .kpi-value .status-dot {
        width: 10px;
        height: 10px;
    }

    .citation-chunk {
        border-left: 3px solid var(--ui-primary);
        background: rgba(99, 102, 241, 0.07);
        border-radius: 0 10px 10px 0;
        padding: 8px 10px;
        margin-top: 2px;
    }

    .citation-chunk-label {
        display: block;
        font-size: 0.64rem;
        font-weight: 800;
        letter-spacing: 0.09em;
        text-transform: uppercase;
        color: var(--text-color);
        opacity: 0.56;
        margin-bottom: 3px;
    }

    .citation-chunk-text {
        font-size: 0.87rem;
        line-height: 1.55;
        color: var(--text-color);
        overflow-wrap: anywhere;
    }

    .latency-bar {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        margin: 4px 0 6px;
        padding: 5px 10px;
        border-radius: 999px;
        font-size: 0.76rem;
        font-weight: 650;
        color: var(--text-color);
        background: rgba(14, 165, 233, 0.10);
        border: 1px solid rgba(14, 165, 233, 0.35);
    }

    .latency-dot {
        width: 6px;
        height: 6px;
        border-radius: 50%;
        background: #0EA5E9;
        box-shadow: 0 0 0 3px rgba(14, 165, 233, 0.16);
    }

    .kpi-sub {
        font-size: 0.72rem;
        color: var(--text-color);
        opacity: 0.62;
        margin-top: 4px;
        word-break: break-all;
    }

    .kpi-badge {
        display: inline-flex;
        align-items: center;
        gap: 5px;
        padding: 2px 8px;
        border-radius: 999px;
        font-size: 0.70rem;
        font-weight: 750;
        border: 1px solid var(--ui-border-soft);
        background: rgba(128, 128, 128, 0.08);
        color: var(--text-color);
        margin-right: 4px;
    }

    .kpi-badge-ok {
        border-color: var(--ui-border-emerald);
        background: rgba(16, 185, 129, 0.12);
        color: var(--ui-emerald-ink);
    }

    .kpi-badge-warn {
        border-color: var(--ui-border-amber);
        background: rgba(245, 158, 11, 0.12);
        color: var(--ui-amber-ink);
    }

    /* ---------------- Responsive ---------------- */
    @media (max-width: 780px) {
        .citation-card {
            flex-direction: column;
        }

        .citation-media {
            width: 100%;
            flex-basis: auto;
        }

        .kpi-grid {
            grid-template-columns: repeat(2, minmax(0, 1fr));
        }
    }
</style>
"""
st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


@st.cache_resource(show_spinner=False)
def get_qdrant_client_cached():
    return create_qdrant_client()


@st.cache_resource(show_spinner="Đang kết nối LanceDB trên Azure ADLS Gen2...")
def get_lancedb_table_cached():
    return open_lancedb_table(config=get_config())


@st.cache_resource(show_spinner="Đang tải model embedding E5...")
def get_embedding_model_cached():
    return get_embedding_model()


@st.cache_data(ttl=300, show_spinner=False)
def load_facet_options(backend: str, target_key: str) -> tuple[list[str], list[str]]:
    try:
        if backend == "lancedb":
            table = get_lancedb_table_cached()
            sources = get_lancedb_facet_values(table, "source")
            categories = get_lancedb_facet_values(table, "category_name")
        else:
            client = get_qdrant_client_cached()
            collection_name = target_key.split("::", 1)[-1]
            sources = get_facet_values(
                client, "source", collection_name=collection_name
            )
            categories = get_facet_values(
                client, "category_name", collection_name=collection_name
            )
        return ["Tất cả"] + sources, ["Tất cả"] + categories
    except Exception:
        return ["Tất cả"], ["Tất cả"]


@st.cache_data(ttl=15, show_spinner=False)
def load_health(backend: str, target_key: str) -> dict:
    if backend == "lancedb":
        cfg = get_config()
        return get_lancedb_health(
            table_name=cfg.get("lancedb_table"),
            config=cfg,
        )
    collection_name = target_key.split("::", 1)[-1]
    return get_collection_health(
        get_qdrant_client_cached(), collection_name=collection_name
    )


def _safe_url(value) -> str:
    url = str(value or "").strip()
    return url if url.startswith(("http://", "https://")) else ""


def _esc(value) -> str:
    return html.escape(str(value or ""), quote=True)


def _sidebar_section(label: str) -> None:
    st.sidebar.markdown(
        f'<div class="sidebar-section-label">{_esc(label)}</div>',
        unsafe_allow_html=True,
    )


def _sidebar_divider() -> None:
    st.sidebar.markdown('<div class="sidebar-divider"></div>', unsafe_allow_html=True)


def _latency_html(text: str) -> str:
    return (
        '<div class="latency-bar"><span class="latency-dot"></span>'
        f"<span>{_esc(text)}</span></div>"
    )


def _score_label(article: dict) -> str:
    score = article.get("score")
    if score is None:
        return ""
    score_type = str(article.get("score_type") or "cosine").lower()
    if score_type == "bm25":
        return f"BM25: {float(score):.4f}"
    if score_type == "relevance":
        return f"Hybrid relevance: {float(score):.4f}"
    return f"Cosine similarity: {float(score):.4f}"


def render_article_cards(articles: list[dict], *, show_score: bool = False) -> None:
    if not articles:
        return
    for index, article in enumerate(articles, start=1):
        title = _esc(article.get("title") or "(Không có tiêu đề)")
        source = _esc(article.get("source") or "Không rõ nguồn")
        category = _esc(article.get("category_name") or "Không rõ chuyên mục")
        published_date = _esc(article.get("published_date") or "Không rõ ngày")
        chunk_text = _esc(article.get("chunk_text") or "")
        sapo = _esc(article.get("sapo") or "")
        comment_total = int(article.get("comment_total") or 0)
        canonical_url = _safe_url(article.get("canonical_url"))
        thumbnail_url = _safe_url(article.get("thumbnail_url"))
        chunk_id = str(article.get("chunk_id") or "")

        if thumbnail_url:
            thumb_html = (
                f'<img src="{_esc(thumbnail_url)}" alt="thumbnail" loading="lazy" />'
            )
        else:
            thumb_html = '<div class="citation-media-placeholder">📰</div>'

        title_html = (
            f'<a href="{_esc(canonical_url)}" target="_blank" rel="noopener">{title}</a>'
            if canonical_url
            else title
        )
        link_html = (
            f'<a class="citation-link" href="{_esc(canonical_url)}" '
            'target="_blank" rel="noopener">Đọc bài gốc ↗</a>'
            if canonical_url
            else ""
        )
        score_html = ""
        if show_score and article.get("score") is not None:
            score_html = (
                f'<span class="pill pill-score">{_esc(_score_label(article))}</span>'
            )
        chunk_badge = (
            '<span class="pill pill-index">Chunk</span>' if chunk_id else ""
        )
        if chunk_text:
            chunk_html = chunk_text.replace("\n", "<br>")
            excerpt_html = (
                '<div class="citation-chunk">'
                '<span class="citation-chunk-label">Đoạn trích khớp nhất</span>'
                f'<div class="citation-chunk-text">{chunk_html}</div>'
                "</div>"
            )
        elif sapo:
            excerpt_html = f'<div class="citation-sapo">{sapo}</div>'
        else:
            excerpt_html = ""
        card = f"""
        <div class="citation-card">
            <div class="citation-media">{thumb_html}</div>
            <div class="citation-body">
                <div class="citation-title">{title_html}</div>
                <div class="pill-row">
                    <span class="pill pill-index">[{index}]</span>
                    <span class="pill pill-source">{source}</span>
                    <span class="pill pill-category">{category}</span>
                    <span class="pill pill-neutral">📅 {published_date}</span>
                    <span class="pill pill-neutral">💬 {comment_total} bình luận</span>
                    {chunk_badge}
                    {score_html}
                </div>
                {excerpt_html}
                <div class="citation-footer">{link_html}</div>
            </div>
        </div>
        """
        st.markdown(card, unsafe_allow_html=True)


def clear_chat() -> None:
    st.session_state["chat_history"] = []


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------
st.markdown(
    """
    <div class="hero-shell">
        <div class="hero-eyebrow">
            <span class="status-dot status-dot-cyan"></span>
            AI-Ready Data Lakehouse · LanceDB on Azure ADLS Gen2 · AMD Token Lab
        </div>
        <div class="hero-title">Vietnam News AI Lakehouse</div>
        <p class="hero-sub">
            Hỏi-Đáp Tin tức strictly grounded · Hybrid Search (Vector + BM25) trên LanceDB
        </p>
    </div>
    """,
    unsafe_allow_html=True,
)

cfg = get_config()
provider_status = llm_provider_status(cfg)
active_backend = (cfg.get("vector_backend") or "lancedb").strip().lower()
if active_backend not in {"lancedb", "qdrant"}:
    active_backend = "lancedb"
lancedb_uri = cfg.get("lancedb_uri") or "az://lakehouse/lancedb"
lancedb_table_name = cfg.get("lancedb_table") or "vn_news_chunks"
qdrant_collection_default = cfg.get("qdrant_collection") or "vn-news-lakehouse"

# ---------------------------------------------------------------------------
# Sidebar: Cấu hình & Bộ lọc
# ---------------------------------------------------------------------------
st.sidebar.markdown(
    """
    <div class="sidebar-brand">
        <div class="sidebar-brand-icon">📰</div>
        <div>
            <div class="sidebar-brand-title">News Lakehouse</div>
            <div class="sidebar-brand-sub">Control Center</div>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

if provider_status["provider"] == "amd":
    badge_label = "LLM: AMD Token Lab"
    badge_class = "llm-badge"
    dot_class = "status-dot-green"
elif provider_status["provider"] == "gemini":
    badge_label = "LLM: Gemini fallback"
    badge_class = "llm-badge llm-badge-warn"
    dot_class = "status-dot-amber"
else:
    badge_label = "LLM: chưa cấu hình"
    badge_class = "llm-badge llm-badge-error"
    dot_class = "status-dot-red"

st.sidebar.markdown(
    f'<div class="{badge_class}"><span class="status-dot {dot_class}"></span>'
    f'<span>{_esc(badge_label)}</span></div>',
    unsafe_allow_html=True,
)

_sidebar_section("Model")
default_model = cfg.get("amd_default_model") or DEFAULT_LLM_MODEL
if default_model not in AMD_MODELS:
    default_model = DEFAULT_LLM_MODEL
selected_model = st.sidebar.selectbox(
    "Model LLM (AMD Token Lab)",
    options=list(AMD_MODELS),
    index=list(AMD_MODELS).index(default_model),
    label_visibility="collapsed",
    help="Mặc định Qwen4-35B-A3B; fallback DeepSeek-V4-Flash-0731, Qwen3.8-27B.",
)

try:
    embedding_model = get_embedding_model_cached()
    if active_backend == "lancedb":
        lancedb_table = get_lancedb_table_cached()
        qdrant_client = None
        collection_name = lancedb_table_name
        backend_cache_key = f"{lancedb_uri}::{lancedb_table_name}"
        backend_short = "LanceDB"
    else:
        qdrant_client = get_qdrant_client_cached()
        lancedb_table = None
        collection_name = qdrant_collection_default
        backend_cache_key = f"qdrant::{collection_name}"
        backend_short = "Qdrant"
except Exception as exc:  # noqa: BLE001
    st.error(f"Không khởi tạo được Vector backend/Embedding: {exc}")
    st.stop()

_sidebar_divider()
_sidebar_section("Tìm kiếm")
search_mode = st.sidebar.selectbox(
    "Chế độ tìm kiếm",
    options=list(SEARCH_MODE_LABELS.keys()),
    format_func=lambda key: SEARCH_MODE_LABELS[key],
    index=list(SEARCH_MODE_LABELS.keys()).index(DEFAULT_SEARCH_MODE),
)
if active_backend != "lancedb" and search_mode == "fts":
    st.sidebar.caption(
        "⚠️ Full-Text BM25 chỉ hỗ trợ LanceDB (VECTOR_BACKEND=lancedb)."
    )

_sidebar_divider()
_sidebar_section("Nguồn & Chuyên mục")
source_options, category_options = load_facet_options(
    active_backend, backend_cache_key
)
selected_source = st.sidebar.selectbox(
    "Đầu báo (source)", source_options, label_visibility="collapsed"
)
selected_category = st.sidebar.selectbox(
    "Chuyên mục (category_name)", category_options, label_visibility="collapsed"
)

_sidebar_divider()
_sidebar_section("Thời gian")
col_from, col_to = st.sidebar.columns(2)
start_date = col_from.date_input("Từ ngày", value=None, key="filter_start_date")
end_date = col_to.date_input("Đến ngày", value=None, key="filter_end_date")
start_iso = start_date.isoformat() if start_date else None
end_iso = end_date.isoformat() if end_date else None
date_filter_complete = bool(start_date) == bool(end_date)
if not date_filter_complete:
    st.sidebar.caption("⚠️ Chọn cả 'Từ ngày' và 'Đến ngày' để áp dụng lọc khoảng ngày.")

_sidebar_divider()
_sidebar_section("Tham số RAG")
top_k = st.sidebar.slider(
    "Số chunk tham khảo (top_k)",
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
if active_backend == "lancedb":
    st.sidebar.caption(f"Vector: `{active_backend}` · `{lancedb_uri}` · `{collection_name}`")
else:
    st.sidebar.caption(f"Vector: `{active_backend}` · collection `{collection_name}`")
if st.sidebar.button("🗑️ Xoá hội thoại"):
    clear_chat()
    st.rerun()

filter_kwargs = {
    "source": None if selected_source == "Tất cả" else selected_source,
    "category_name": None if selected_category == "Tất cả" else selected_category,
    "start_date": start_iso if date_filter_complete else None,
    "end_date": end_iso if date_filter_complete else None,
}


def run_search(query_text: str, *, mode: str) -> list[dict]:
    if active_backend == "lancedb":
        return search_lancedb_chunks(
            query_text,
            table=lancedb_table,
            config=cfg,
            search_mode=mode,
            embedder=embedding_model,
            top_k=int(top_k),
            score_threshold=float(score_threshold),
            **filter_kwargs,
        )
    if mode == "fts":
        raise RuntimeError(
            "Full-Text BM25 chỉ hỗ trợ LanceDB; hãy chọn Hybrid/Vector hoặc VECTOR_BACKEND=lancedb."
        )
    return semantic_search(
        query_text,
        backend="qdrant",
        client=qdrant_client,
        embedder=embedding_model,
        collection_name=collection_name,
        top_k=int(top_k),
        score_threshold=float(score_threshold),
        **filter_kwargs,
    )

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
        "Câu trả lời chỉ dựa trên Top-K đoạn bài báo truy xuất từ LanceDB "
        f"(chế độ `{SEARCH_MODE_LABELS[search_mode]}`), trích dẫn [1], [2] kèm tiêu đề và ngày đăng."
    )
    if "chat_history" not in st.session_state:
        st.session_state["chat_history"] = []

    for message in st.session_state["chat_history"]:
        role = message.get("role", "assistant")
        avatar = "🧑‍💻" if role == "user" else "🤖"
        with st.chat_message(role, avatar=avatar):
            st.markdown(message.get("content", ""))
            if message.get("latency_text"):
                st.markdown(
                    _latency_html(message["latency_text"]),
                    unsafe_allow_html=True,
                )
            if message.get("sources"):
                st.markdown("**Nguồn trích dẫn:**")
                render_article_cards(message["sources"], show_score=True)

    if not st.session_state["chat_history"]:
        st.markdown(
            """
            <div class="empty-state">
                <div class="empty-icon">✨</div>
                <div class="empty-title">Bắt đầu hỏi về tin tức hôm nay</div>
                <div class="empty-desc">
                    Ví dụ: “Giáo viên TP HCM gặp khó khăn gì với KPI?” hoặc
                    “Có tin tức gì về thị trường xe?” — câu trả lời luôn kèm nguồn trích dẫn
                    và đoạn văn khớp nhất từ LanceDB.
                </div>
                <div class="pill-row pill-row-center">
                    <span class="pill pill-neutral">🔒 Strictly grounded</span>
                    <span class="pill pill-source">LanceDB · Azure ADLS</span>
                    <span class="pill pill-score">E5 · 384d</span>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    prompt = st.chat_input("Hỏi về tin tức hôm nay... (ví dụ: KPI giáo viên TP HCM)")
    if prompt:
        st.session_state["chat_history"].append({"role": "user", "content": prompt})
        with st.chat_message("user", avatar="🧑‍💻"):
            st.markdown(prompt)
        with st.chat_message("assistant", avatar="🤖"):
            with st.spinner(
                f"Đang tìm trên LanceDB ({SEARCH_MODE_LABELS[search_mode]}) & gọi LLM..."
            ):
                try:
                    if active_backend == "lancedb":
                        rag_result = rag_query(
                            prompt,
                            config=cfg,
                            table=lancedb_table,
                            search_mode=search_mode,
                            embedder=embedding_model,
                            llm_model=selected_model,
                            top_k=int(top_k),
                            score_threshold=float(score_threshold),
                            **filter_kwargs,
                        )
                        answer = rag_result["answer"]
                        articles = rag_result["chunks"]
                        retrieval_ms = rag_result["retrieval_ms"]
                        llm_ms = rag_result["llm_ms"]
                    else:
                        if search_mode == "fts":
                            raise RuntimeError(
                                "Full-Text BM25 chỉ hỗ trợ LanceDB; hãy chọn Hybrid/Vector."
                            )
                        retrieval_started = time.perf_counter()
                        articles = semantic_search(
                            prompt,
                            backend="qdrant",
                            client=qdrant_client,
                            embedder=embedding_model,
                            collection_name=collection_name,
                            top_k=int(top_k),
                            score_threshold=float(score_threshold),
                            **filter_kwargs,
                        )
                        retrieval_ms = (
                            time.perf_counter() - retrieval_started
                        ) * 1000.0
                        llm_started = time.perf_counter()
                        answer = (
                            generate_rag_answer(prompt, articles, model=selected_model)
                            if articles
                            else NO_CONTEXT_ANSWER
                        )
                        llm_ms = (time.perf_counter() - llm_started) * 1000.0

                    latency_text = (
                        f"{backend_short}: {retrieval_ms:.0f}ms • "
                        f"LLM: {llm_ms / 1000.0:.2f}s"
                    )
                    st.markdown(answer)
                    st.markdown(_latency_html(latency_text), unsafe_allow_html=True)
                    if articles:
                        st.markdown("**Nguồn trích dẫn:**")
                        render_article_cards(articles, show_score=True)
                    st.session_state["chat_history"].append(
                        {
                            "role": "assistant",
                            "content": answer,
                            "sources": articles,
                            "latency_text": latency_text,
                        }
                    )
                except Exception as exc:  # noqa: BLE001
                    st.error(f"Lỗi truy vấn/RAG: {exc}")

with tab_search:
    st.subheader("🔎 Tìm kiếm Ngữ nghĩa (Hybrid Search: Vector + BM25)")
    st.caption(
        f"Chế độ hiện tại: `{SEARCH_MODE_LABELS[search_mode]}` — tìm nhanh trên LanceDB, "
        "không gọi LLM; hiển thị điểm tương đồng và đoạn văn khớp nhất."
    )
    with st.form("semantic_search_form"):
        search_col, button_col = st.columns([5, 1], vertical_alignment="bottom")
        with search_col:
            search_query = st.text_input(
                "Tìm kiếm bài báo theo ngữ nghĩa",
                placeholder="Ví dụ: học sinh TP HCM đánh giá giáo viên bằng KPI",
                label_visibility="collapsed",
            )
        with button_col:
            search_submitted = st.form_submit_button(
                "🔍 Tìm kiếm",
                type="primary",
                use_container_width=True,
            )
    if search_submitted:
        if not search_query.strip():
            st.warning("Hãy nhập câu truy vấn.")
        else:
            try:
                retrieval_started = time.perf_counter()
                results = run_search(search_query, mode=search_mode)
                retrieval_ms = (time.perf_counter() - retrieval_started) * 1000.0
                if not results:
                    st.info(
                        "Không tìm thấy đoạn bài viết phù hợp. "
                        "Hãy thử giảm ngưỡng hoặc mở rộng bộ lọc."
                    )
                else:
                    st.success(
                        f"Tìm thấy {len(results)} đoạn bài viết phù hợp "
                        f"({SEARCH_MODE_LABELS[search_mode]})."
                    )
                    st.markdown(
                        _latency_html(
                            f"{backend_short}: {retrieval_ms:.0f}ms"
                        ),
                        unsafe_allow_html=True,
                    )
                    render_article_cards(results, show_score=True)
            except Exception as exc:  # noqa: BLE001
                st.error(f"Lỗi tìm kiếm: {exc}")

with tab_health:
    st.subheader("🩺 Trạng thái Hệ thống (Demo Health Check)")
    st.caption(
        "Kiểm tra nhanh Vector Serving trước giờ bảo vệ: bảng LanceDB trên Azure ADLS Gen2, "
        "tổng số chunk/bài viết và trạng thái FTS/Vector index."
    )
    if st.button("🔄 Làm mới trạng thái"):
        load_health.clear()
        st.rerun()
    try:
        health = load_health(active_backend, backend_cache_key)
        if active_backend == "lancedb":
            total_chunks = health.get("total_chunks", 0)
            unique_articles = health.get("unique_articles", 0)
            chunks_display = (
                f"{int(total_chunks):,}"
                if isinstance(total_chunks, int)
                else str(total_chunks)
            )
            articles_display = (
                f"{int(unique_articles):,}"
                if isinstance(unique_articles, int)
                else str(unique_articles)
            )
            exists = bool(health.get("exists"))
            status_text = "GREEN" if exists else str(health.get("status", "MISSING")).upper()
            status_css = "kpi-value-green" if exists else "kpi-value-amber"
            status_dot = "status-dot-green" if exists else "status-dot-amber"
            fts_ok = bool(health.get("fts_index"))
            vector_ok = bool(health.get("vector_index"))
            fts_badge = (
                f'<span class="kpi-badge {"kpi-badge-ok" if fts_ok else "kpi-badge-warn"}">'
                f'<span class="status-dot {"status-dot-green" if fts_ok else "status-dot-amber"}"></span>'
                f'FTS {"ON" if fts_ok else "OFF"}</span>'
            )
            vector_badge = (
                f'<span class="kpi-badge {"kpi-badge-ok" if vector_ok else "kpi-badge-warn"}">'
                f'<span class="status-dot {"status-dot-green" if vector_ok else "status-dot-amber"}"></span>'
                f'Vector {"ON" if vector_ok else "OFF"}</span>'
            )
            table_name_display = health.get("table", collection_name)
            uri_display = health.get("uri", lancedb_uri)
            st.markdown(
                f"""
                <div class="kpi-grid">
                    <div class="kpi-card">
                        <div class="kpi-label">LanceDB Table</div>
                        <div class="kpi-value">{_esc(table_name_display)}</div>
                        <div class="kpi-sub">{_esc(uri_display)}</div>
                    </div>
                    <div class="kpi-card">
                        <div class="kpi-label">Total chunks</div>
                        <div class="kpi-value">{_esc(chunks_display)}</div>
                        <div class="kpi-sub">Full-text chunks đã embed</div>
                    </div>
                    <div class="kpi-card">
                        <div class="kpi-label">Unique articles</div>
                        <div class="kpi-value">{_esc(articles_display)}</div>
                        <div class="kpi-sub">global_article_id duy nhất</div>
                    </div>
                    <div class="kpi-card">
                        <div class="kpi-label">Status</div>
                        <div class="kpi-value {status_css}">
                            <span class="status-dot {status_dot}"></span>{_esc(status_text)}
                        </div>
                        <div class="kpi-sub">{fts_badge}{vector_badge}</div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            if exists:
                st.success(
                    "✅ LanceDB trên Azure ADLS Gen2 sẵn sàng — "
                    f"table `{table_name_display}` tại `{uri_display}`."
                )
            else:
                st.warning(
                    f"Bảng LanceDB chưa sẵn sàng: {health.get('status')} "
                    f"({health.get('error', 'chưa có dữ liệu')})"
                )
            safe_health = json.loads(json.dumps(health, default=str))
            st.json(safe_health, expanded=False)
        else:
            points_count = health.get("points_count")
            points_display = (
                f"{int(points_count):,}"
                if isinstance(points_count, int)
                else str(points_count)
            )
            status_text = str(health.get("status", "-")).upper()
            status_lower = status_text.lower()
            status_css = (
                "kpi-value-green" if status_lower == "green" else "kpi-value-amber"
            )
            status_dot = (
                "status-dot-green" if status_lower == "green" else "status-dot-amber"
            )
            st.markdown(
                f"""
                <div class="kpi-grid">
                    <div class="kpi-card">
                        <div class="kpi-label">Collection</div>
                        <div class="kpi-value">{_esc(health.get("collection", collection_name))}</div>
                    </div>
                    <div class="kpi-card">
                        <div class="kpi-label">Points</div>
                        <div class="kpi-value">{_esc(points_display)}</div>
                    </div>
                    <div class="kpi-card">
                        <div class="kpi-label">Vector size</div>
                        <div class="kpi-value">{_esc(health.get("vector_size") or "-")}</div>
                    </div>
                    <div class="kpi-card">
                        <div class="kpi-label">Status</div>
                        <div class="kpi-value {status_css}">
                            <span class="status-dot {status_dot}"></span>{_esc(status_text)}
                        </div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
            if status_lower == "green":
                st.success("✅ Qdrant collection đang ở trạng thái GREEN — sẵn sàng demo.")
            else:
                st.warning(f"Trạng thái collection: {health.get('status')}")
            safe_health = json.loads(json.dumps(health, default=str))
            st.json(safe_health, expanded=False)
    except Exception as exc:  # noqa: BLE001
        st.error(f"Không đọc được trạng thái Vector Serving: {exc}")
