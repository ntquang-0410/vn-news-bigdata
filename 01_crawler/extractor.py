"""Bóc tách toàn bộ thông tin thô của một bài báo.

Hỗ trợ VnExpress, Tuổi Trẻ, Dân trí và fallback generic. Khác biệt giữa các
site nằm trong ``crawler/sites.py``; file này xử lý phần dùng chung.
"""

from __future__ import annotations

import json
import re
import unicodedata
from typing import Any, Iterable, Iterator
from urllib.parse import urlparse

import soupsieve
from bs4 import BeautifulSoup, NavigableString, Tag

from .sites import SiteConfig, get_site_config
from .utils import absolutize, clean_text, parse_datetime, unique_preserve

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

_TAG_SPLIT_RE = re.compile(r"\s*[,;]\s*")
_CREDIT_RE = re.compile(
    r"(?:Ảnh|Nguồn|Video|Đồ họa|Infographic|Ảnh minh họa)\s*:\s*(.+)$",
    re.IGNORECASE,
)
_ARTICLE_ID_RE = re.compile(r"-(\d{6,})\.(?:html?|htm)$", re.IGNORECASE)


def _js_unescape(value: str) -> str:
    """Giải mã chuỗi escape kiểu JS/JSON (\\u1ea5...)."""
    try:
        return json.loads('"' + value + '"')
    except ValueError:
        return value.replace("\\'", "'").replace("\\\\", "\\")


def _parse_js_object(payload: str) -> dict[str, str]:
    """Đọc object JS đơn giản chỉ gồm cặp key/value dạng chuỗi."""
    result: dict[str, str] = {}
    for key, value in _DATALAYER_PAIR_RE.findall(payload):
        result[_js_unescape(key)] = _js_unescape(value)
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


def _jsonld_breadcrumb(jsonld: list[Any]) -> list[dict[str, str]]:
    result: list[dict[str, str]] = []

    def walk(items: Any) -> None:
        if not isinstance(items, list):
            return
        for entry in items:
            if isinstance(entry, list):
                walk(entry)
                continue
            if not isinstance(entry, dict):
                continue
            item = entry.get("item")
            name = entry.get("name")
            if not name and isinstance(item, dict):
                name = item.get("name")
            href = ""
            if isinstance(item, str):
                href = item
            elif isinstance(item, dict):
                href = str(item.get("@id") or item.get("url") or "")
            if name:
                result.append({"text": clean_text(str(name)), "href": href})

    for node in _jsonld_nodes(jsonld):
        types = node.get("@type")
        if isinstance(types, str):
            types = [types]
        if types and "BreadcrumbList" in types:
            walk(node.get("itemListElement"))
    return result


# ---------------------------------------------------------------------------
# Nội dung bài viết
# ---------------------------------------------------------------------------


def _classes(tag: Tag) -> set[str]:
    value = tag.get("class") or []
    if isinstance(value, str):
        value = [value]
    return set(value)


def _attr(tag: Tag | None, name: str) -> str | None:
    if not isinstance(tag, Tag):
        return None
    value = tag.get(name)
    if value is None:
        return None
    if isinstance(value, list):
        value = " ".join(str(v) for v in value)
    return str(value)


def _matches(tag: Tag, selector: str) -> bool:
    if not selector:
        return False
    try:
        return soupsieve.match(selector, tag)
    except Exception:
        return False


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


def _image_from_figure(fig: Tag, base_url: str, config: SiteConfig) -> dict[str, Any]:
    img = fig.find("img")
    attrs: dict[str, str] = {}
    if isinstance(img, Tag):
        for key, value in img.attrs.items():
            if isinstance(value, list):
                value = " ".join(str(v) for v in value)
            attrs[str(key)] = str(value)

    src = None
    for attr_name in config.image_attrs:
        candidate = attrs.get(attr_name)
        if candidate and not candidate.startswith("data:"):
            src = candidate
            break

    meta_url = fig.find("meta", attrs={"itemprop": "url"})
    if not src and isinstance(meta_url, Tag):
        src = _attr(meta_url, "content")

    meta_href = fig.find("meta", attrs={"itemprop": "href"})
    source = fig.find("source")
    srcset = attrs.get("data-srcset") or attrs.get("srcset")
    if not srcset and isinstance(source, Tag):
        srcset = _attr(source, "data-srcset") or _attr(source, "srcset")

    caption_el = None
    for selector in config.caption:
        caption_el = fig.select_one(selector)
        if isinstance(caption_el, Tag):
            break
    caption = ""
    caption_html = ""
    credit = ""
    if isinstance(caption_el, Tag):
        caption = _text_of(caption_el)
        caption_html = str(caption_el.decode_contents()).strip()
        em = caption_el.find("em")
        if isinstance(em, Tag):
            credit = clean_text(em.get_text(" ", strip=True))
        else:
            m = _CREDIT_RE.search(caption)
            if m:
                credit = m.group(1).strip()
        credit = credit.rstrip(").,;").strip()

    def meta_content(itemprop: str) -> str | None:
        node = fig.find("meta", attrs={"itemprop": itemprop})
        return _attr(node, "content")

    return {
        "type": "image",
        "src": absolutize(base_url, src) if src and not src.startswith("data:") else None,
        "original_src": absolutize(base_url, attrs.get("data-original"))
        if attrs.get("data-original")
        else None,
        "srcset": srcset,
        "alt": clean_text(attrs.get("alt")),
        "title": clean_text(attrs.get("title")),
        "caption": caption,
        "caption_html": caption_html,
        "credit": credit,
        "link": absolutize(base_url, _attr(meta_href, "content")) if meta_href else None,
        "width": meta_content("width") or attrs.get("width") or attrs.get("data-width"),
        "height": meta_content("height") or attrs.get("height") or attrs.get("data-height"),
        "photo_id": attrs.get("data-photo-id"),
        "attrs": attrs,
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
        "caption": _text_of(caption_el) if isinstance(caption_el, Tag) else "",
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


def _embed_block(tag: Tag, base_url: str, config: SiteConfig) -> dict[str, Any]:
    iframe = tag.find("iframe")
    video = tag.find("video")
    source = tag.find("source")
    embed_url = None
    if isinstance(iframe, Tag):
        embed_url = _attr(iframe, "data-src") or _attr(iframe, "src")
    if not embed_url and isinstance(video, Tag):
        embed_url = _attr(video, "data-src") or _attr(video, "src")
    if not embed_url and isinstance(source, Tag):
        embed_url = _attr(source, "data-src") or _attr(source, "src")

    caption_el = None
    for selector in ("figcaption", ".desc_cation", ".des_caption", ".desc-cation"):
        caption_el = tag.select_one(selector)
        if isinstance(caption_el, Tag):
            break
    return {
        "type": "embed",
        "embed_url": absolutize(base_url, embed_url),
        "html": str(tag),
        "text": _text_of(tag),
        "caption": _text_of(caption_el) if isinstance(caption_el, Tag) else "",
        "links": _links_in(tag, base_url),
    }


def _related_block(tag: Tag, base_url: str) -> dict[str, Any]:
    """Box tin liên quan chèn giữa bài (Tuổi Trẻ và một số site khác)."""
    items: list[dict[str, Any]] = []
    candidates = tag.select("li[data-url], li[data-title]")
    if candidates:
        for li in candidates:
            href = _attr(li, "data-url")
            title = _attr(li, "data-title")
            if not title:
                link = li.find("a", href=True)
                title = _text_of(link) if isinstance(link, Tag) else _text_of(li)
            img = li.find("img")
            image = _attr(li, "data-avatar") or _attr(img, "data-src") or _attr(img, "src")
            items.append(
                {
                    "title": clean_text(title),
                    "href": absolutize(base_url, href),
                    "image": absolutize(base_url, image) if image else None,
                    "date": _attr(li, "data-date"),
                }
            )
    else:
        link = tag.find("a", href=True)
        if isinstance(link, Tag):
            img = tag.find("img")
            items.append(
                {
                    "title": clean_text(
                        _attr(tag, "data-title") or _text_of(link) or _text_of(tag)
                    ),
                    "href": absolutize(base_url, _attr(link, "href")),
                    "image": absolutize(
                        base_url,
                        _attr(tag, "data-avatar")
                        or _attr(img, "data-src")
                        or _attr(img, "src"),
                    )
                    if (_attr(tag, "data-avatar") or isinstance(img, Tag))
                    else None,
                    "date": _attr(tag, "data-date"),
                }
            )

    return {
        "type": "related",
        "items": items,
        "text": "\n".join(item.get("title", "") for item in items),
        "html": str(tag),
        "links": [
            {"text": item["title"], "href": item["href"]}
            for item in items
            if item.get("href")
        ],
    }


def _is_bold_lead(paragraph: Tag) -> bool:
    """<p><strong>Tiêu đề phụ</strong></p> — dùng ở Dân trí."""
    children = [child for child in paragraph.children if isinstance(child, Tag)]
    if len(children) != 1 or children[0].name not in {"strong", "b"}:
        return False
    text = _text_of(paragraph)
    return 0 < len(text) <= 200 and not paragraph.find(["a", "img", "br"])


def _iter_blocks(node: Tag, base_url: str, config: SiteConfig) -> Iterator[dict[str, Any]]:
    """Duyệt cây nội dung, trả về block theo đúng thứ tự xuất hiện."""
    for child in node.children:
        if isinstance(child, NavigableString):
            continue
        if not isinstance(child, Tag):
            continue
        if _matches(child, config.css("skip")):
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
            is_subtitle = "subtitle" in classes
            if "description" in classes:
                yield {
                    "type": "sapo",
                    "text": _text_of(child),
                    "html": str(child),
                    "links": _links_in(child, base_url),
                }
            elif is_subtitle or (config.promote_bold_p and _is_bold_lead(child)):
                yield {
                    "type": "heading",
                    "level": 2,
                    "text": _text_of(child),
                    "html": str(child),
                }
            elif "Image" in classes or "caption" in classes:
                text = _text_of(child)
                if text:
                    yield {"type": "caption", "text": text, "html": str(child)}
            else:
                yield {
                    "type": "paragraph",
                    "text": _text_of(child),
                    "html": str(child),
                    "links": _links_in(child, base_url),
                }
            continue

        if name == "figure":
            if child.find(["iframe", "video"]):
                yield _embed_block(child, base_url, config)
            elif child.find("img") or "tplCaption" in classes:
                yield _image_from_figure(child, base_url, config)
            else:
                yield _embed_block(child, base_url, config)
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
            yield _embed_block(child, base_url, config)
            continue

        if name in {"div", "section", "span", "article"}:
            if _matches(child, config.css("related_box")):
                yield _related_block(child, base_url)
                continue
            if child.find(["iframe", "video"]):
                yield _embed_block(child, base_url, config)
                continue
            has_structured = child.find(
                ["p", "figure", "table", "ul", "ol", "h2", "h3", "blockquote", "iframe"]
            )
            if has_structured:
                yield from _iter_blocks(child, base_url, config)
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
            yield {"type": "html", "tag": name, "text": text, "html": str(child)}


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
    if block_type == "related":
        return "\n".join(item.get("title", "") for item in block.get("items", []))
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
            src = block.get("src") or block.get("original_src") or ""
            caption = block.get("caption") or block.get("alt") or ""
            lines.append(f"![{caption}]({src})")
            if caption:
                credit = block.get("credit") or ""
                already_credited = bool(_CREDIT_RE.search(caption))
                suffix = f" ({credit})" if credit and not already_credited else ""
                lines.append(f"*{caption}*{suffix}")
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
        elif block_type == "related":
            lines.append("**Tin liên quan:**")
            for item in block.get("items", []):
                lines.append(f"- [{item.get('title', '')}]({item.get('href') or ''})")
            lines.append("")
        elif block_type == "source":
            lines.extend([f"*Nguồn: {block['text']}*", ""])
        elif block.get("text"):
            lines.extend([block["text"], ""])
    return "\n".join(lines).strip() + "\n"


# ---------------------------------------------------------------------------
# Tổng hợp một trang
# ---------------------------------------------------------------------------


_BRAND_AUTHORS = {
    "vnexpress",
    "báo vnexpress",
    "dân trí",
    "dan tri",
    "báo dân trí",
    "tuổi trẻ",
    "tuoi tre",
    "tuổi trẻ online",
    "tuoi tre online",
}


def _is_url(value: str) -> bool:
    return bool(re.match(r"^https?://", value.strip(), flags=re.IGNORECASE))


def _extract_authors(
    soup: BeautifulSoup,
    meta: dict[str, Any],
    news_article: dict[str, Any],
    config: SiteConfig,
) -> list[str]:
    authors: list[str] = []

    author = news_article.get("author")
    if isinstance(author, dict):
        if author.get("name"):
            authors.append(clean_text(str(author["name"])))
    elif isinstance(author, list):
        for item in author:
            if isinstance(item, dict) and item.get("name"):
                authors.append(clean_text(str(item["name"])))
            elif isinstance(item, str):
                authors.append(clean_text(item))
    elif isinstance(author, str):
        authors.append(clean_text(author))

    for selector in config.authors:
        for tag in soup.select(selector):
            text = _text_of(tag)
            if text:
                authors.append(text)

    for selector in (".box_about_author .name_au", "p.author", ".author", "[itemprop='author']"):
        for tag in soup.select(selector):
            text = _text_of(tag)
            if text:
                authors.append(text)

    brand = clean_text(str(_first(meta.get("og:site_name")) or ""))
    brand_key = brand.casefold().strip()
    brand_key = re.sub(r"^báo\s+", "", brand_key)

    def is_brand(value: str) -> bool:
        key = value.casefold().strip()
        return (
            key in _BRAND_AUTHORS
            or (bool(brand_key) and key in {brand_key, brand_key.replace(" online", "")})
            or key.endswith(".vn")
            or _is_url(value)
        )

    for key in ("author", "its_author_name", "article:author"):
        value = meta.get(key)
        values = value if isinstance(value, list) else [value]
        for item in values:
            if not item:
                continue
            text = clean_text(str(item))
            if key == "article:author" and _is_url(text):
                continue
            if text and not is_brand(text):
                authors.append(text)

    datalayer = extract_datalayer(soup)["values"]
    if datalayer.get("articleAuthorName"):
        authors.append(datalayer["articleAuthorName"])

    return unique_preserve(
        [unicodedata.normalize("NFC", a) for a in authors if a.strip()]
    )


def _extract_author_links(
    soup: BeautifulSoup, meta: dict[str, Any], config: SiteConfig, base_url: str
) -> list[str]:
    links: list[str] = []
    value = meta.get("article:author")
    for item in value if isinstance(value, list) else [value]:
        if item and _is_url(str(item)):
            links.append(str(item).strip())
    for a in soup.select("a[rel~='author'][href], a[rel='author'][href]"):
        href = _attr(a, "href")
        if href:
            links.append(href)
    for selector in config.authors:
        for a in soup.select(selector):
            if a.name == "a" and _attr(a, "href"):
                links.append(_attr(a, "href") or "")
    links = [
        link
        for link in links
        if not any(
            social in link
            for social in (
                "facebook.com",
                "twitter.com",
                "x.com",
                "youtube.com",
                "tiktok.com",
                "instagram.com",
            )
        )
    ]
    return unique_preserve([absolutize(base_url, l) or "" for l in links if l])


def _extract_tags(
    meta: dict[str, Any],
    datalayer: dict[str, str],
    config: SiteConfig,
    soup: BeautifulSoup,
) -> list[str]:
    tags: list[str] = []

    for key in ("its_tag", "news_keywords", "keywords"):
        value = meta.get(key)
        values = value if isinstance(value, list) else [value]
        for item in values:
            if not item:
                continue
            tags.extend(part.strip() for part in _TAG_SPLIT_RE.split(str(item)))

    if datalayer.get("articleTags"):
        tags.extend(part.strip() for part in _TAG_SPLIT_RE.split(datalayer["articleTags"]))

    if config.tags_mode == "dantri":
        for a in soup.select("a[href*='/tim-kiem/']"):
            text = _text_of(a)
            if text:
                tags.append(text)

    # article:tag của VnExpress có thể chứa topic có dấu phẩy bên trong.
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


def _extract_breadcrumb(
    soup: BeautifulSoup, config: SiteConfig, jsonld: list[Any], base_url: str
) -> list[dict[str, str]]:
    result: list[dict[str, str]] = []
    for selector in config.breadcrumb:
        for a in soup.select(selector):
            text = _text_of(a)
            if not text:
                continue
            result.append(
                {"text": text, "href": absolutize(base_url, _attr(a, "href")) or ""}
            )
        if result:
            return result
    return _jsonld_breadcrumb(jsonld)


def _extract_visible_date(soup: BeautifulSoup, config: SiteConfig) -> dict[str, Any] | None:
    for selector in config.published:
        node = soup.select_one(selector)
        if not isinstance(node, Tag):
            continue
        value = _attr(node, "datetime") or _attr(node, "content") or _text_of(node)
        parsed = parse_datetime(value)
        if parsed:
            return parsed
    node = soup.select_one("time[datetime]")
    if isinstance(node, Tag):
        return parse_datetime(_attr(node, "datetime") or _text_of(node))
    return None


def _extract_comment_config(soup: BeautifulSoup) -> dict[str, Any] | None:
    # VnExpress: JSON cấu hình component bình luận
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

    # Dân trí / Tuổi Trẻ: section#comment hoặc data-count-comment
    for selector in ("#comment[data-objectid]", "[data-module='comment'][data-objectid]"):
        node = soup.select_one(selector)
        if isinstance(node, Tag):
            return {
                "type": "comment",
                "article_id": _attr(node, "data-objectid"),
                "module": _attr(node, "data-module"),
                "site_id": None,
                "source_selector": selector,
            }

    node = soup.select_one("[data-count-comment]")
    if isinstance(node, Tag):
        article_id = _attr(node, "data-count-comment")
        count_text = _text_of(node)
        return {
            "type": "comment",
            "article_id": article_id,
            "module": "comment",
            "site_id": None,
            "source_selector": "[data-count-comment]",
            "comment_count_hint": int(count_text) if count_text.isdigit() else None,
        }
    return None


def _extract_article(soup: BeautifulSoup, base_url: str, config: SiteConfig) -> dict[str, Any]:
    article = None
    for selector in config.content:
        article = soup.select_one(selector)
        if isinstance(article, Tag):
            break
    if not isinstance(article, Tag):
        return {
            "found": False,
            "blocks": [],
            "text": "",
            "markdown": "",
            "images": [],
            "tables": [],
            "embeds": [],
            "stats": {},
        }

    blocks = list(_iter_blocks(article, base_url, config))

    title = ""
    for selector in config.title:
        node = soup.select_one(selector)
        if isinstance(node, Tag):
            title = _text_of(node)
            if title:
                break
    if not title:
        node = article.select_one("h1")
        if isinstance(node, Tag):
            title = _text_of(node)

    sapo = ""
    for selector in config.sapo:
        node = article.select_one(selector) or soup.select_one(selector)
        if isinstance(node, Tag):
            sapo = _text_of(node)
            if sapo:
                break
    if not sapo:
        node = article.select_one("p.description")
        if isinstance(node, Tag):
            sapo = _text_of(node)

    # Đảm bảo title/sapo luôn có trong chuỗi block (để Markdown đầy đủ),
    # kể cả khi chúng nằm ngoài vùng nội dung (Dân trí, Tuổi Trẻ).
    if title and not any(block.get("type") == "title" for block in blocks):
        blocks.insert(
            0,
            {"type": "title", "level": 1, "text": title, "html": f"<h1>{title}</h1>"},
        )
    if sapo and not any(block.get("type") == "sapo" for block in blocks):
        index = 1 if blocks and blocks[0].get("type") == "title" else 0
        blocks.insert(
            index,
            {"type": "sapo", "text": sapo, "html": f"<p>{sapo}</p>", "links": []},
        )

    location_stamp = ""
    loc_el = article.select_one("p.description .location-stamp") or soup.select_one(
        "p.description .location-stamp"
    )
    if isinstance(loc_el, Tag):
        location_stamp = _text_of(loc_el)

    # Ghi nguồn cuối bài (Dân trí)
    source_note = None
    for selector in config.source_note:
        node = soup.select_one(selector)
        if isinstance(node, Tag) and _text_of(node):
            source_note = {
                "text": _text_of(node),
                "html": str(node),
                "links": _links_in(node, base_url),
            }
            blocks.append(
                {
                    "type": "source",
                    "text": source_note["text"],
                    "html": source_note["html"],
                    "links": source_note["links"],
                }
            )
            break

    body_blocks = [b for b in blocks if b.get("type") not in {"title", "sapo"}]
    plain_text = "\n\n".join(
        text for text in (_block_plain_text(b) for b in body_blocks) if text
    )
    plain_text = re.sub(r"\n{3,}", "\n\n", plain_text).strip()

    images = [b for b in blocks if b.get("type") == "image"]
    tables = [b for b in blocks if b.get("type") == "table"]
    embeds = [b for b in blocks if b.get("type") == "embed"]
    related = [b for b in blocks if b.get("type") == "related"]

    words = re.findall(r"\S+", plain_text)
    return {
        "found": True,
        "title": title,
        "sapo": sapo,
        "location_stamp": location_stamp,
        "source_note": source_note,
        "blocks": blocks,
        "text": plain_text,
        "markdown": blocks_to_markdown(blocks),
        "stats": {
            "chars": len(plain_text),
            "words": len(words),
            "paragraphs": sum(1 for b in blocks if b.get("type") == "paragraph"),
            "headings": sum(1 for b in blocks if b.get("type") == "heading"),
            "images": len(images),
            "tables": len(tables),
            "embeds": len(embeds),
            "related_boxes": len(related),
        },
        "images": images,
        "tables": tables,
        "embeds": embeds,
        "related_boxes": related,
    }


def _jsonld_images(news_article: dict[str, Any]) -> list[str]:
    values = news_article.get("image") or []
    if isinstance(values, str):
        values = [values]
    result: list[str] = []
    for item in values:
        if isinstance(item, str):
            result.append(item)
        elif isinstance(item, dict):
            url = item.get("url") or item.get("@id")
            if url:
                result.append(str(url))
    return result


def _first(value: Any) -> Any:
    if isinstance(value, list):
        return value[0] if value else None
    return value


def extract_page(html: str, url: str) -> dict[str, Any]:
    """Hàm chính: nhận HTML + URL, trả về dict dữ liệu thô có cấu trúc."""
    soup = BeautifulSoup(html, "lxml")
    base_url = url
    config = get_site_config(url)

    meta_entries, meta = extract_meta(soup)
    jsonld = extract_jsonld(soup)
    news_article = find_news_article(jsonld)
    datalayer_info = extract_datalayer(soup)
    datalayer = datalayer_info["values"]

    article = _extract_article(soup, base_url, config)

    # Fallback title/sapo từ meta nếu selector không khớp.
    og_title = _first(meta.get("og:title"))
    if not article.get("title") and og_title:
        article["title"] = clean_text(str(og_title))
    if not article.get("sapo"):
        description = _first(meta.get("og:description") or meta.get("description"))
        if isinstance(description, list):
            description = description[0]
        if description:
            article["sapo"] = clean_text(str(description))

    canonical_el = soup.find("link", rel="canonical")
    canonical = absolutize(base_url, _attr(canonical_el, "href")) if canonical_el else None

    article_id = _first(meta.get("tt_article_id")) or datalayer.get("articleId")
    if isinstance(article_id, list):
        article_id = article_id[0]
    if not article_id:
        data_id = soup.select_one("[data-idnews]")
        if isinstance(data_id, Tag):
            article_id = _attr(data_id, "data-idnews")
    if not article_id:
        m = _ARTICLE_ID_RE.search(urlparse(base_url).path)
        if m:
            article_id = m.group(1)

    visible_date = _extract_visible_date(soup, config)

    pubdate = parse_datetime(str(_first(meta.get("pubdate")))) if meta.get("pubdate") else None
    lastmod = parse_datetime(str(_first(meta.get("lastmod")))) if meta.get("lastmod") else None
    if not pubdate and news_article.get("datePublished"):
        pubdate = parse_datetime(str(news_article["datePublished"]))
    if not lastmod and news_article.get("dateModified"):
        lastmod = parse_datetime(str(news_article["dateModified"]))
    if not pubdate and visible_date:
        pubdate = visible_date
    if not lastmod and meta.get("article_updatetime"):
        lastmod = parse_datetime(str(meta["article_updatetime"]))

    tags = _extract_tags(meta, datalayer, config, soup)
    if news_article.get("keywords"):
        keywords = news_article["keywords"]
        if isinstance(keywords, str):
            keywords = _TAG_SPLIT_RE.split(keywords)
        if isinstance(keywords, list):
            tags = unique_preserve([*tags, *(str(k) for k in keywords if k)])

    authors = _extract_authors(soup, meta, news_article, config)
    author_links = _extract_author_links(soup, meta, config, base_url)
    section = _extract_breadcrumb(soup, config, jsonld, base_url)

    article_sections = news_article.get("articleSection") or []
    if isinstance(article_sections, str):
        article_sections = [article_sections]

    og_image = _first(meta.get("og:image"))
    images = list(article.get("images", []))
    image_urls = unique_preserve(
        [
            *(img.get("src") or "" for img in images),
            *(img.get("original_src") or "" for img in images),
            og_image or "",
            *_jsonld_images(news_article),
        ]
    )
    # Ảnh chính để tải về (tránh tải nhiều biến thể của cùng một ảnh).
    primary_image_urls = unique_preserve(
        [
            *(img.get("src") or img.get("original_src") or "" for img in images),
            og_image or "",
        ]
    )

    page_links: list[dict[str, str]] = []
    seen_links: set[str] = set()
    for a in soup.find_all("a", href=True):
        href = absolutize(base_url, _attr(a, "href"))
        if not href or href.startswith("javascript:"):
            continue
        key = href.split("#")[0]
        if key in seen_links:
            continue
        seen_links.add(key)
        page_links.append({"text": _text_of(a), "href": href})

    article_links = [
        link for block in article.get("blocks", []) for link in block.get("links", [])
    ]

    category_ids = meta.get("tt_list_folder")
    if category_ids and isinstance(category_ids, str):
        category_ids = [part.strip() for part in category_ids.split(",") if part.strip()]

    return {
        "source": {
            "site": urlparse(url).netloc,
            "site_name": config.name,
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
            "open_graph": {k: v for k, v in meta.items() if str(k).startswith("og:")},
            "twitter": {k: v for k, v in meta.items() if str(k).startswith("twitter:")},
        },
        "json_ld": jsonld,
        "news_article": news_article,
        "datalayer": datalayer_info,
        "js_vars": extract_js_vars(soup),
        "article": {
            **article,
            "authors": authors,
            "author_links": author_links,
            "publisher": clean_text(str(_first(meta.get("og:site_name")) or "")) or None,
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
            "keywords": meta.get("keywords") or news_article.get("keywords"),
            "site_id_detail": meta.get("tt_site_id_detail"),
            "image_urls": image_urls,
            "primary_image_urls": primary_image_urls,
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
