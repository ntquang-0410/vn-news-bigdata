"""Bóc tách toàn bộ thông tin thô của một bài báo VnExpress."""

from __future__ import annotations

import json
import re
import unicodedata
from typing import Any, Iterable, Iterator
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup, NavigableString, Tag

from .utils import (
    absolutize,
    clean_text,
    parse_datetime,
    unique_preserve,
)

# ---------------------------------------------------------------------------
# Regex dùng cho các đoạn JS nhúng trong trang
# ---------------------------------------------------------------------------

_DATALAYER_RE = re.compile(r"dataLayer\.push\(\s*(\{.*?\})\s*\)", re.DOTALL)
_DATALAYER_PAIR_RE = re.compile(
    r"'((?:[^'\\]|\\.)*)'\s*:\s*'((?:[^'\\]|\\.)*)'", re.DOTALL
)
_JS_VAR_RE = re.compile(
    r"var\s+(article_id|site_id|SITE_ID|PAGE_FOLDER|PAGE_DETAIL|article_type)\s*=\s*"
    r"(['\"]?)([^'\";\s]+)\2"
)

_TAG_SPLIT_RE = re.compile(r"\s*,\s*")
_CREDIT_RE = re.compile(
    r"(?:Ảnh|Nguồn|Video|Đồ họa|Infographic|Ảnh minh họa)\s*:\s*(.+)$",
    re.IGNORECASE,
)


def _parse_js_object(payload: str) -> dict[str, str]:
    """Đọc object JS đơn giản chỉ gồm cặp key/value dạng chuỗi."""
    result: dict[str, str] = {}
    for key, value in _DATALAYER_PAIR_RE.findall(payload):
        key = key.replace("\\'", "'").replace("\\\\", "\\")
        value = value.replace("\\'", "'").replace("\\\\", "\\")
        result[key] = value
    return result


def extract_datalayer(soup: BeautifulSoup) -> dict[str, Any]:
    """Gom các lệnh dataLayer.push(...) thành dict + giữ bản raw."""
    merged: dict[str, str] = {}
    pushes: list[dict[str, str]] = []
    for script in soup.find_all("script"):
        text = script.string or script.get_text() or ""
        if "dataLayer.push" not in text:
            continue
        for payload in _DATALAYER_RE.findall(text):
            obj = _parse_js_object(payload)
            if obj:
                pushes.append(obj)
                merged.update(obj)
    return {"values": merged, "pushes": pushes}


def extract_js_vars(soup: BeautifulSoup) -> dict[str, str]:
    result: dict[str, str] = {}
    for script in soup.find_all("script"):
        text = script.string or script.get_text() or ""
        if not text:
            continue
        for name, _, value in _JS_VAR_RE.findall(text):
            result.setdefault(name, value)
    return result


# ---------------------------------------------------------------------------
# Metadata
# ---------------------------------------------------------------------------


def extract_meta(soup: BeautifulSoup) -> tuple[list[dict[str, str]], dict[str, Any]]:
    """Trả về (danh sách meta thô, dict tra cứu nhanh)."""
    entries: list[dict[str, str]] = []
    lookup: dict[str, Any] = {}
    for tag in soup.find_all("meta"):
        attrs = tag.attrs or {}
        key = None
        kind = None
        for candidate in ("property", "name", "http-equiv", "itemprop", "charset"):
            if candidate in attrs:
                key = str(attrs[candidate])
                kind = candidate
                break
        if not key:
            continue
        content = attrs.get("content", "")
        if isinstance(content, list):
            content = " ".join(content)
        entry = {"attribute": kind or "", "key": key, "content": str(content)}
        entries.append(entry)

        existing = lookup.get(key)
        if existing is None:
            lookup[key] = content
        elif isinstance(existing, list):
            existing.append(content)
        else:
            lookup[key] = [existing, content]
    return entries, lookup


def extract_jsonld(soup: BeautifulSoup) -> list[Any]:
    items: list[Any] = []
    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw = script.string or script.get_text() or ""
        raw = raw.strip()
        if not raw:
            continue
        try:
            items.append(json.loads(raw))
        except ValueError:
            items.append({"__raw__": raw, "__error__": "invalid JSON-LD"})
    return items


def _jsonld_nodes(jsonld: list[Any]) -> Iterator[dict[str, Any]]:
    for item in jsonld:
        if not isinstance(item, dict):
            continue
        graph = item.get("@graph")
        if isinstance(graph, list):
            for node in graph:
                if isinstance(node, dict):
                    yield node
        else:
            yield item


def find_news_article(jsonld: list[Any]) -> dict[str, Any]:
    for node in _jsonld_nodes(jsonld):
        types = node.get("@type")
        if isinstance(types, str):
            types = [types]
        if types and any("Article" in t for t in types):
            return node
    return {}


# ---------------------------------------------------------------------------
# Nội dung bài viết
# ---------------------------------------------------------------------------


def _classes(tag: Tag) -> set[str]:
    value = tag.get("class") or []
    if isinstance(value, str):
        value = [value]
    return set(value)


def _links_in(tag: Tag, base_url: str) -> list[dict[str, str]]:
    links: list[dict[str, str]] = []
    for a in tag.find_all("a", href=True):
        href = absolutize(base_url, a.get("href"))
        if not href:
            continue
        links.append({"text": clean_text(a.get_text(" ", strip=True)), "href": href})
    return links


def _text_of(tag: Tag) -> str:
    return clean_text(tag.get_text(" ", strip=True))


def _image_from_figure(fig: Tag, base_url: str) -> dict[str, Any]:
    img = fig.find("img")
    src = None
    srcset = None
    alt = None
    if isinstance(img, Tag):
        src = img.get("data-src") or img.get("src")
        srcset = img.get("data-srcset") or img.get("srcset")
        alt = img.get("alt")

    meta_url = fig.find("meta", attrs={"itemprop": "url"})
    meta_href = fig.find("meta", attrs={"itemprop": "href"})
    source = fig.find("source")
    if source:
        srcset = srcset or source.get("data-srcset") or source.get("srcset")

    if meta_url and meta_url.get("content"):
        src = src or meta_url.get("content")

    caption_el = fig.find("figcaption")
    caption = ""
    caption_html = ""
    credit = ""
    if isinstance(caption_el, Tag):
        caption = _text_of(caption_el)
        caption_html = str(caption_el.decode_contents()).strip()
        em = caption_el.find("em")
        if em:
            credit = clean_text(em.get_text(" ", strip=True))
        else:
            m = _CREDIT_RE.search(caption)
            if m:
                credit = m.group(1).strip()

    def _meta_content(itemprop: str) -> str | None:
        node = fig.find("meta", attrs={"itemprop": itemprop})
        if isinstance(node, Tag) and node.get("content"):
            return str(node["content"])
        return None

    return {
        "type": "image",
        "src": absolutize(base_url, src) if src and not str(src).startswith("data:") else None,
        "srcset": srcset,
        "alt": clean_text(alt),
        "caption": caption,
        "caption_html": caption_html,
        "credit": credit,
        "link": absolutize(base_url, meta_href.get("content")) if meta_href else None,
        "width": _meta_content("width") or (img.get("width") if isinstance(img, Tag) else None),
        "height": _meta_content("height") or (img.get("height") if isinstance(img, Tag) else None),
        "itemprop": img.get("itemprop") if isinstance(img, Tag) else None,
    }


def _table_block(table: Tag, base_url: str) -> dict[str, Any]:
    rows: list[list[str]] = []
    row_html: list[str] = []
    for tr in table.find_all("tr"):
        cells = tr.find_all(["th", "td"])
        if not cells:
            continue
        rows.append([_text_of(cell) for cell in cells])
        row_html.append(str(tr.decode_contents()).strip())

    caption_el = table.find("caption")
    return {
        "type": "table",
        "caption": _text_of(caption_el) if caption_el else "",
        "rows": rows,
        "row_html": row_html,
        "html": str(table),
        "text": "\n".join(" | ".join(row) for row in rows),
        "links": _links_in(table, base_url),
    }


def _list_block(tag: Tag, base_url: str) -> dict[str, Any]:
    ordered = tag.name == "ol"
    items: list[dict[str, Any]] = []
    for li in tag.find_all("li", recursive=False):
        items.append(
            {
                "text": _text_of(li),
                "html": str(li),
                "links": _links_in(li, base_url),
            }
        )
    return {
        "type": "list",
        "ordered": ordered,
        "items": items,
        "text": "\n".join(item["text"] for item in items),
        "html": str(tag),
    }


def _embed_block(tag: Tag, base_url: str) -> dict[str, Any]:
    iframe = tag.find("iframe")
    video = tag.find("video")
    source = tag.find("source")
    embed_url = None
    if iframe:
        embed_url = iframe.get("data-src") or iframe.get("src")
    if not embed_url and video:
        embed_url = video.get("data-src") or video.get("src")
    if not embed_url and source:
        embed_url = source.get("data-src") or source.get("src")

    caption_el = tag.find("figcaption") or tag.find(class_=re.compile("desc_cation|des_caption"))
    return {
        "type": "embed",
        "embed_url": absolutize(base_url, embed_url),
        "html": str(tag),
        "text": _text_of(tag),
        "caption": _text_of(caption_el) if caption_el else "",
        "links": _links_in(tag, base_url),
    }


def _iter_blocks(node: Tag, base_url: str) -> Iterator[dict[str, Any]]:
    """Duyệt cây nội dung, trả về block theo đúng thứ tự xuất hiện."""
    for child in node.children:
        if isinstance(child, NavigableString):
            continue
        if not isinstance(child, Tag):
            continue

        name = child.name
        classes = _classes(child)

        if name == "h1":
            if "title-detail" in classes:
                yield {
                    "type": "title",
                    "level": 1,
                    "text": _text_of(child),
                    "html": str(child),
                }
            else:
                text = _text_of(child)
                if text:
                    yield {"type": "heading", "level": 1, "text": text, "html": str(child)}
            continue

        if name in {"h2", "h3", "h4", "h5", "h6"}:
            text = _text_of(child)
            if text:
                yield {
                    "type": "heading",
                    "level": int(name[1]),
                    "text": text,
                    "html": str(child),
                }
            continue

        if name == "p":
            if "description" in classes:
                yield {
                    "type": "sapo",
                    "text": _text_of(child),
                    "html": str(child),
                    "links": _links_in(child, base_url),
                }
            elif "Image" in classes or "caption" in classes:
                text = _text_of(child)
                if text:
                    yield {
                        "type": "caption",
                        "text": text,
                        "html": str(child),
                    }
            else:
                yield {
                    "type": "paragraph",
                    "text": _text_of(child),
                    "html": str(child),
                    "links": _links_in(child, base_url),
                }
            continue

        if name == "figure":
            if "tplCaption" in classes or child.find("img"):
                yield _image_from_figure(child, base_url)
            else:
                yield _embed_block(child, base_url)
            continue

        if name == "table":
            yield _table_block(child, base_url)
            continue

        if name in {"ul", "ol"}:
            yield _list_block(child, base_url)
            continue

        if name == "blockquote":
            yield {
                "type": "quote",
                "text": _text_of(child),
                "html": str(child),
                "links": _links_in(child, base_url),
            }
            continue

        if name in {"iframe", "video"}:
            yield _embed_block(child, base_url)
            continue

        if name in {"div", "section", "span", "article"}:
            # Container đặc biệt: gallery, embed, box thông tin...
            if child.find(["iframe", "video"]):
                yield _embed_block(child, base_url)
                continue
            has_structured = child.find(
                ["p", "figure", "table", "ul", "ol", "h2", "h3", "blockquote", "iframe"]
            )
            if has_structured:
                yield from _iter_blocks(child, base_url)
                continue
            text = _text_of(child)
            if text:
                yield {
                    "type": "html",
                    "tag": name,
                    "text": text,
                    "html": str(child),
                    "links": _links_in(child, base_url),
                }
            continue

        text = _text_of(child)
        if text:
            yield {
                "type": "html",
                "tag": name,
                "text": text,
                "html": str(child),
            }


def _block_plain_text(block: dict[str, Any]) -> str:
    block_type = block.get("type")
    if block_type == "table":
        rows = block.get("rows") or []
        return "\n".join(" | ".join(row) for row in rows)
    if block_type == "list":
        return "\n".join(item.get("text", "") for item in block.get("items", []))
    if block_type == "image":
        parts = [block.get("caption", ""), block.get("credit", "")]
        return "\n".join(p for p in parts if p)
    return block.get("text", "")


def blocks_to_markdown(blocks: Iterable[dict[str, Any]]) -> str:
    lines: list[str] = []
    for block in blocks:
        block_type = block.get("type")
        if block_type == "title":
            lines.extend([f"# {block['text']}", ""])
        elif block_type == "sapo":
            lines.extend([f"> {block['text']}", ""])
        elif block_type == "heading":
            level = min(int(block.get("level", 2)), 6)
            lines.extend([f"{'#' * level} {block['text']}", ""])
        elif block_type == "paragraph":
            lines.extend([block["text"], ""])
        elif block_type == "caption":
            lines.extend([f"*{block['text']}*", ""])
        elif block_type == "image":
            src = block.get("src") or ""
            caption = block.get("caption") or block.get("alt") or ""
            lines.append(f"![{caption}]({src})")
            if caption:
                credit = block.get("credit")
                lines.append(f"*{caption}*" + (f" ({credit})" if credit else ""))
            lines.append("")
        elif block_type == "table":
            rows = block.get("rows") or []
            if rows:
                width = max(len(row) for row in rows)
                normalized = [row + [""] * (width - len(row)) for row in rows]
                lines.append("| " + " | ".join(normalized[0]) + " |")
                lines.append("| " + " | ".join(["---"] * width) + " |")
                for row in normalized[1:]:
                    lines.append("| " + " | ".join(row) + " |")
                if block.get("caption"):
                    lines.extend(["", f"*{block['caption']}*"])
                lines.append("")
        elif block_type == "list":
            for item in block.get("items", []):
                lines.append(f"- {item.get('text', '')}")
            lines.append("")
        elif block_type == "quote":
            lines.extend([f"> {block['text']}", ""])
        elif block_type == "embed":
            lines.extend([f"[Embed]({block.get('embed_url') or ''})", ""])
        elif block.get("text"):
            lines.extend([block["text"], ""])
    return "\n".join(lines).strip() + "\n"


# ---------------------------------------------------------------------------
# Tổng hợp một trang
# ---------------------------------------------------------------------------


def _extract_authors(
    soup: BeautifulSoup, meta: dict[str, Any], news_article: dict[str, Any]
) -> list[str]:
    authors: list[str] = []

    # JSON-LD
    author = news_article.get("author")
    if isinstance(author, dict):
        name = author.get("name")
        if name:
            authors.append(clean_text(str(name)))
    elif isinstance(author, list):
        for item in author:
            if isinstance(item, dict) and item.get("name"):
                authors.append(clean_text(str(item["name"])))
            elif isinstance(item, str):
                authors.append(clean_text(item))
    elif isinstance(author, str):
        authors.append(clean_text(author))

    # Meta
    for key in ("author", "article:author", "its_author_name"):
        value = meta.get(key)
        if isinstance(value, list):
            authors.extend(str(v) for v in value)
        elif value:
            authors.append(str(value))

    # Hiển thị trên bài
    for selector in (
        ".box_about_author .name_au",
        "p.author",
        ".author",
        "[itemprop='author']",
        ".info-author .name",
    ):
        for tag in soup.select(selector):
            text = _text_of(tag)
            if text:
                authors.append(text)

    # dataLayer
    datalayer = extract_datalayer(soup)["values"]
    if datalayer.get("articleAuthorName"):
        authors.append(datalayer["articleAuthorName"])

    return unique_preserve(authors)


def _extract_tags(meta: dict[str, Any], datalayer: dict[str, str]) -> list[str]:
    tags: list[str] = []
    # Các nguồn này là danh sách phân tách bằng dấu phẩy, đáng tin cậy hơn
    # article:tag (trường này có thể chứa tên topic có dấu phẩy bên trong).
    for key in ("its_tag", "news_keywords", "keywords"):
        value = meta.get(key)
        values = value if isinstance(value, list) else [value]
        for item in values:
            if not item:
                continue
            tags.extend(part.strip() for part in _TAG_SPLIT_RE.split(str(item)))
    if datalayer.get("articleTags"):
        tags.extend(part.strip() for part in _TAG_SPLIT_RE.split(datalayer["articleTags"]))

    # Fallback: article:tag, loại bỏ tên topic (có thể chứa dấu phẩy).
    if not tags:
        topic = (datalayer.get("article_topic") or "").strip()
        value = meta.get("article:tag")
        values = value if isinstance(value, list) else [value]
        for item in values:
            if not item:
                continue
            cleaned = str(item)
            if topic:
                cleaned = cleaned.replace(topic, "")
            tags.extend(part.strip() for part in _TAG_SPLIT_RE.split(cleaned))

    normalized = [unicodedata.normalize("NFC", tag) for tag in tags if tag]
    return unique_preserve(normalized)


def _extract_breadcrumb(soup: BeautifulSoup, base_url: str) -> list[dict[str, str]]:
    result: list[dict[str, str]] = []
    for a in soup.select(".breadcrumb li a, ul.breadcrumb a"):
        result.append(
            {
                "text": _text_of(a),
                "href": absolutize(base_url, a.get("href")) or "",
            }
        )
    return result


def _extract_comment_config(soup: BeautifulSoup) -> dict[str, Any] | None:
    for node in soup.select("[data-component-input]"):
        raw = node.get("data-component-input")
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except ValueError:
            continue
        if isinstance(data, dict) and "article_id" in data:
            return data
    return None


def _extract_article(soup: BeautifulSoup, base_url: str) -> dict[str, Any]:
    article = soup.select_one("article.fck_detail") or soup.select_one("article")
    if article is None:
        return {"found": False, "blocks": [], "text": "", "markdown": ""}

    blocks = list(_iter_blocks(article, base_url))

    title = ""
    title_el = article.select_one("h1.title-detail") or soup.select_one("h1.title-detail")
    if title_el:
        title = _text_of(title_el)

    sapo = ""
    location_stamp = ""
    sapo_el = article.select_one("p.description")
    if sapo_el:
        sapo = _text_of(sapo_el)
        loc_el = sapo_el.select_one(".location-stamp")
        if loc_el:
            location_stamp = _text_of(loc_el)

    body_blocks = [b for b in blocks if b.get("type") not in {"title", "sapo"}]
    plain_text = "\n\n".join(
        text for text in (_block_plain_text(b) for b in body_blocks) if text
    )
    plain_text = re.sub(r"\n{3,}", "\n\n", plain_text).strip()

    images = [b for b in blocks if b.get("type") == "image"]
    tables = [b for b in blocks if b.get("type") == "table"]
    embeds = [b for b in blocks if b.get("type") == "embed"]

    words = re.findall(r"\S+", plain_text)
    return {
        "found": True,
        "title": title,
        "sapo": sapo,
        "location_stamp": location_stamp,
        "blocks": blocks,
        "text": plain_text,
        "markdown": blocks_to_markdown(blocks),
        "stats": {
            "chars": len(plain_text),
            "words": len(words),
            "paragraphs": sum(1 for b in blocks if b.get("type") == "paragraph"),
            "images": len(images),
            "tables": len(tables),
            "embeds": len(embeds),
        },
        "images": images,
        "tables": tables,
        "embeds": embeds,
    }


def extract_page(html: str, url: str) -> dict[str, Any]:
    """Hàm chính: nhận HTML + URL, trả về dict dữ liệu thô có cấu trúc."""
    soup = BeautifulSoup(html, "lxml")
    base_url = url

    meta_entries, meta = extract_meta(soup)
    jsonld = extract_jsonld(soup)
    news_article = find_news_article(jsonld)
    datalayer_info = extract_datalayer(soup)
    datalayer = datalayer_info["values"]

    article = _extract_article(soup, base_url)

    canonical_el = soup.find("link", rel="canonical")
    canonical = absolutize(base_url, canonical_el.get("href")) if canonical_el else None

    article_id = (
        meta.get("tt_article_id")
        or datalayer.get("articleId")
        or (re.search(r"-(\d+)\.html", url) or [None, None])[1]
    )
    if isinstance(article_id, list):
        article_id = article_id[0]

    pubdate = parse_datetime(meta.get("pubdate"))
    lastmod = parse_datetime(meta.get("lastmod"))
    visible_date_el = soup.select_one(".header-content .date, .width-detail-photo .date")
    visible_date = parse_datetime(_text_of(visible_date_el)) if visible_date_el else None
    up_epoch = meta.get("article_updatetime")
    if up_epoch and not lastmod:
        lastmod = parse_datetime(str(up_epoch))

    if news_article:
        if not pubdate and news_article.get("datePublished"):
            pubdate = parse_datetime(str(news_article["datePublished"]))
        if not lastmod and news_article.get("dateModified"):
            lastmod = parse_datetime(str(news_article["dateModified"]))

    tags = _extract_tags(meta, datalayer)
    if news_article.get("keywords"):
        keywords = news_article["keywords"]
        if isinstance(keywords, str):
            keywords = _TAG_SPLIT_RE.split(keywords)
        tags = unique_preserve([*tags, *(str(k) for k in keywords)])

    # Ảnh đại diện + ảnh trong bài
    og_image = meta.get("og:image")
    if isinstance(og_image, list):
        og_image = og_image[0]
    images = list(article.get("images", []))
    image_urls = unique_preserve(
        [
            *(img.get("src") or "" for img in images),
            og_image or "",
        ]
    )

    # Toàn bộ link trong trang (kể cả menu) và link trong bài
    page_links: list[dict[str, str]] = []
    seen_links: set[str] = set()
    for a in soup.find_all("a", href=True):
        href = absolutize(base_url, a.get("href"))
        if not href or href.startswith("javascript:"):
            continue
        key = href.split("#")[0]
        if key in seen_links:
            continue
        seen_links.add(key)
        page_links.append({"text": _text_of(a), "href": href})

    article_links = [
        link
        for block in article.get("blocks", [])
        for link in block.get("links", [])
    ]

    authors = _extract_authors(soup, meta, news_article)
    section = _extract_breadcrumb(soup, base_url)

    article_sections = news_article.get("articleSection") or []
    if isinstance(article_sections, str):
        article_sections = [article_sections]

    category_ids = meta.get("tt_list_folder")
    if category_ids and isinstance(category_ids, str):
        category_ids = [part.strip() for part in category_ids.split(",") if part.strip()]

    return {
        "source": {
            "site": urlparse(url).netloc,
            "url": url,
            "canonical": canonical,
            "article_id": article_id,
            "fetched_at": None,
            "language": (soup.html.get("lang") if soup.html else None),
        },
        "http": {},
        "meta": {
            "tags": meta_entries,
            "lookup": meta,
            "open_graph": {
                k: v for k, v in meta.items() if str(k).startswith("og:")
            },
            "twitter": {
                k: v for k, v in meta.items() if str(k).startswith("twitter:")
            },
        },
        "json_ld": jsonld,
        "news_article": news_article,
        "datalayer": datalayer_info,
        "js_vars": extract_js_vars(soup),
        "article": {
            **article,
            "authors": authors,
            "published_at": pubdate,
            "modified_at": lastmod,
            "visible_date": visible_date,
            "section": section,
            "category_ids": category_ids,
            "topics": unique_preserve(
                [
                    datalayer.get("article_topic", ""),
                    *(str(s) for s in article_sections),
                ]
            ),
            "tags": tags,
            "keywords": meta.get("keywords"),
            "site_id_detail": meta.get("tt_site_id_detail"),            "image_urls": image_urls,
            "page_links": page_links,
            "links": article_links,
        },
        "comments_config": _extract_comment_config(soup),
        "counts": {
            "page_links": len(page_links),
            "article_links": len(article_links),
            "images": len(images),
        },
    }
