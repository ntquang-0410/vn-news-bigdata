"""Cấu hình bóc tách theo từng site.

Mỗi site chỉ khác nhau ở selector và một vài quy tắc nội dung; phần còn lại
(meta, JSON-LD, block, storage) dùng chung.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse


@dataclass(frozen=True)
class SiteConfig:
    name: str
    hosts: tuple[str, ...]

    # Selector nội dung chính (thử lần lượt)
    content: tuple[str, ...]
    title: tuple[str, ...]
    sapo: tuple[str, ...] = ()
    authors: tuple[str, ...] = ()
    breadcrumb: tuple[str, ...] = ()
    published: tuple[str, ...] = ()
    modified: tuple[str, ...] = ()

    # Loại bỏ các khối UI/QC
    skip: tuple[str, ...] = ()
    # Box "tin liên quan" chèn giữa bài
    related_box: tuple[str, ...] = ()
    # Ghi nguồn cuối bài
    source_note: tuple[str, ...] = ()

    # Ưu tiên thuộc tính ảnh (data-original thường là ảnh gốc)
    image_attrs: tuple[str, ...] = ("data-src", "data-original", "src")
    caption: tuple[str, ...] = ("figcaption",)
    # Coi <p><strong>...</strong></p> là heading phụ
    promote_bold_p: bool = False

    tags_mode: str = "meta"  # meta | vnexpress | dantri
    comments_mode: str = ""  # vnexpress | none

    def css(self, field: str) -> str:
        values = getattr(self, field)
        return ", ".join(values)


VNEXPRESS = SiteConfig(
    name="vnexpress",
    hosts=("vnexpress.net",),
    content=("article.fck_detail", "article"),
    title=("h1.title-detail", "h1"),
    sapo=("p.description",),
    authors=(".box_about_author .name_au", "p.author", ".author"),
    breadcrumb=(".breadcrumb li a", "ul.breadcrumb a"),
    published=(".header-content .date", ".width-detail-photo .date"),
    skip=(".readmore-body-box", ".box_quangcao", ".paywall-paragraph-overlay"),
    image_attrs=("data-src", "src"),
    tags_mode="vnexpress",
    comments_mode="vnexpress",
)

TUOITRE = SiteConfig(
    name="tuoitre",
    hosts=("tuoitre.vn",),
    content=(
        ".detail-content[data-role='content']",
        ".detail-content",
        "article",
    ),
    title=("h1.detail-title", "h1[itemprop='headline']", "h1"),
    sapo=("p.detail-sapo", "p[itemprop='description']"),
    authors=(".detail-author .author-info a.name", ".detail-author .name"),
    breadcrumb=(".detail-cate a",),
    published=("time[data-role='publishdate']", "time[itemprop='datePublished']"),
    skip=(".readmore-body-box",),
    related_box=(
        "div[type='RelatedNewsBox']",
        "div[type^='Related']",
        ".VCSortableInPreviewMode.alignRight",
    ),
    image_attrs=("data-src", "data-original", "src"),
    tags_mode="meta",
    comments_mode="none",
)

DANTRI = SiteConfig(
    name="dantri",
    hosts=("dantri.com.vn",),
    content=(
        "article [data-slot='content']",
        "[data-slot='content']",
        "article#articleContent",
        "article",
    ),
    title=("h1[data-slot='title']", "h1"),
    sapo=("[data-slot='sapo']",),
    authors=("a[rel='author']", "article a[rel='author']"),
    published=("article time[datetime]", "time[datetime]"),
    skip=("[data-slot='ads-in-content']",),
    source_note=("[data-slot='source']",),
    image_attrs=("data-src", "data-original", "src"),
    promote_bold_p=True,
    tags_mode="dantri",
    comments_mode="none",
)

GENERIC = SiteConfig(
    name="generic",
    hosts=(),
    content=(
        "article [itemprop='articleBody']",
        "[itemprop='articleBody']",
        "article.fck_detail",
        ".article-content",
        ".detail-content",
        ".content-detail",
        "article",
        "main",
    ),
    title=("h1[itemprop='headline']", "h1.article-title", "h1"),
    sapo=(
        "[itemprop='description']",
        "p.description",
        ".sapo",
        ".article-sapo",
        ".detail-sapo",
    ),
    authors=("a[rel='author']", "[itemprop='author']", ".author"),
    breadcrumb=(".breadcrumb a", "nav[aria-label='Breadcrumb'] a"),
    published=("time[itemprop='datePublished']", "time[datetime]"),
    image_attrs=("data-src", "data-original", "src"),
    tags_mode="meta",
    comments_mode="none",
)

SITES: tuple[SiteConfig, ...] = (VNEXPRESS, TUOITRE, DANTRI)


def get_site_config(url: str) -> SiteConfig:
    host = urlparse(url).netloc.lower().split(":")[0]
    if host.startswith("www."):
        host = host[4:]
    for config in SITES:
        if any(host == item or host.endswith("." + item) for item in config.hosts):
            return config
    return GENERIC
