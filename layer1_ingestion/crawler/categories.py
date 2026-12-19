"""Khám phá cấu trúc category và liệt kê URL bài viết của từng site.

- VnExpress: menu chính + `nav.nav-folder` ở trang category; phân trang `-pN`.
- Tuổi Trẻ: menu chính + `ul.sub-category`; phân trang `/timeline/<zone>/trang-N.htm`.
- Dân trí: menu nhiều cấp `ol.menu-wrap-v3`; phân trang `/trang-N.htm`.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlparse, urlunparse

from bs4 import BeautifulSoup, Tag

from .fetcher import Fetcher, FetchError
from .sites import get_site_config
from .utils import absolutize, clean_text

ARTICLE_PATTERNS = {
    "vnexpress": re.compile(r"-(\d{5,})\.html?$", re.IGNORECASE),
    "tuoitre": re.compile(r"-(\d{15,20})\.htm$", re.IGNORECASE),
    "dantri": re.compile(r"-(\d{15,20})\.htm$", re.IGNORECASE),
}
ARTICLE_PATTERN_GENERIC = re.compile(r"-(\d{5,})\.(?:html?|htm)$", re.IGNORECASE)

MAX_PAGE_SAFETY = 500


def _site(url: str) -> str:
    return get_site_config(url).name


def _text(tag: Tag | None) -> str:
    return clean_text(tag.get_text(" ", strip=True)) if isinstance(tag, Tag) else ""


def _clean_url(url: str) -> str:
    parsed = urlparse(url)
    return urlunparse((parsed.scheme, parsed.netloc, parsed.path, "", "", ""))


def _category_entry(
    name: str,
    href: str | None,
    page_url: str,
    *,
    level: int = 1,
    zone_id: str | None = None,
    category_id: str | None = None,
    children: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    url = absolutize(page_url, href) if href else None
    if url:
        url = _clean_url(url)
    return {
        "name": clean_text(name),
        "url": url,
        "level": level,
        "zone_id": zone_id,
        "category_id": category_id,
        "children": children or [],
    }


# ---------------------------------------------------------------------------
# Menu / category tree
# ---------------------------------------------------------------------------


def _top_categories(html: str, page_url: str, site: str) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    result: list[dict[str, Any]] = []

    if site == "vnexpress":
        nav = soup.select_one("nav.main-nav")
        if not nav:
            return result
        for li in nav.select("ul.parent > li"):
            a = li.find("a", href=True)
            if not isinstance(a, Tag):
                continue
            href = a.get("href") or ""
            if not href or href.startswith(("javascript:", "#")):
                continue
            if not li.get("data-id"):
                continue
            item = _category_entry(
                _text(a), href, page_url, category_id=str(li.get("data-id"))
            )
            if item["name"] and item["url"]:
                result.append(item)

    elif site == "tuoitre":
        nav = soup.select_one("nav.header__nav")
        if not nav:
            return result
        for li in nav.select("ul.menu-nav > li"):
            a = li.find("a", href=True)
            if not isinstance(a, Tag):
                continue
            href = a.get("href") or ""
            if not href or href == "/" or href.startswith(("javascript:", "#")):
                continue
            item = _category_entry(_text(a), href, page_url)
            if item["name"] and item["url"]:
                result.append(item)

    elif site == "dantri":
        nav = soup.select_one("nav[role='navigation']") or soup.select_one("nav.menu")
        if not nav:
            return result
        top = nav.select_one("ol.menu-wrap-v3") or nav.find("ol")
        if not isinstance(top, Tag):
            return result
        for li in top.find_all("li", recursive=False):
            a = li.find("a", href=True)
            if not isinstance(a, Tag):
                continue
            href = a.get("href") or ""
            if not href or href in {"https://dantri.com.vn/", "/"}:
                continue
            children: list[dict[str, Any]] = []
            for subli in li.select("ol.submenu li"):
                suba = subli.find("a", href=True)
                if not isinstance(suba, Tag):
                    continue
                child = _category_entry(
                    _text(suba), suba.get("href"), page_url, level=2
                )
                if child["name"] and child["url"]:
                    children.append(child)
            item = _category_entry(_text(a), href, page_url, children=children)
            if item["name"] and item["url"]:
                result.append(item)

    return _dedupe_categories(result)


def _subcategories(html: str, page_url: str, site: str) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    result: list[dict[str, Any]] = []

    if site == "vnexpress":
        nav = soup.select_one("nav.nav-folder")
        if isinstance(nav, Tag):
            for li in nav.select("ul.ul-nav-folder.parent > li"):
                a = li.find("a", href=True)
                if not isinstance(a, Tag):
                    continue
                item = _category_entry(_text(a), a.get("href"), page_url, level=2)
                if item["name"] and item["url"]:
                    result.append(item)

    elif site == "tuoitre":
        ul = soup.select_one(".list__breadcrumb ul.sub-category")
        if isinstance(ul, Tag):
            for li in ul.find_all("li", recursive=False):
                a = li.find("a", href=True)
                if not isinstance(a, Tag):
                    continue
                item = _category_entry(
                    _text(a),
                    a.get("href"),
                    page_url,
                    level=2,
                    zone_id=str(li.get("data-zoneid") or "") or None,
                )
                if item["name"] and item["url"]:
                    result.append(item)

    elif site == "dantri":
        # Dân trí đã lấy children trực tiếp từ menu trang chủ.
        pass

    return _dedupe_categories(result)


def _dedupe_categories(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    result: list[dict[str, Any]] = []
    for item in items:
        key = (item.get("url") or "").rstrip("/")
        if not key or key in seen:
            continue
        seen.add(key)
        result.append(item)
    return result


def build_category_tree(
    home_url: str,
    *,
    fetcher: Fetcher | None = None,
    include_children: bool = True,
    max_categories: int | None = None,
) -> dict[str, Any]:
    """Đọc trang chủ và trả về cây category của site."""
    fetcher = fetcher or Fetcher()
    site = _site(home_url)
    home = fetcher.get(home_url, encoding="utf-8")
    categories = _top_categories(home.text, home.final_url, site)

    if max_categories is not None:
        categories = categories[:max_categories]

    if include_children and site in {"vnexpress", "tuoitre"}:
        for category in categories:
            url = category.get("url")
            if not url:
                continue
            try:
                page = fetcher.get(url, encoding="utf-8")
            except FetchError:
                continue
            category["children"] = _subcategories(page.text, page.final_url, site)
            if site == "tuoitre":
                zone = _tuoitre_zone_id(page.text, url)
                if zone:
                    category["zone_id"] = zone

    return {
        "site": site,
        "home": home_url,
        "fetched_at": home.fetched_at,
        "total_categories": len(categories),
        "total_urls": sum(1 + len(c.get("children") or []) for c in categories),
        "categories": categories,
    }


# ---------------------------------------------------------------------------
# Article URL discovery
# ---------------------------------------------------------------------------


def _tuoitre_zone_id(html: str, page_url: str) -> str | None:
    soup = BeautifulSoup(html, "lxml")
    path = urlparse(page_url).path.rstrip("/")

    for li in soup.select(".list__breadcrumb li[data-zoneid]"):
        a = li.find("a", href=True)
        if not isinstance(a, Tag):
            continue
        href = absolutize(page_url, a.get("href"))
        if href and urlparse(href).path.rstrip("/") == path:
            value = li.get("data-zoneid")
            if value:
                return str(value)

    for tag in soup.select("[data-zone]"):
        value = tag.get("data-zone")
        if value:
            return str(value)
    return None


def _tuoitre_zone_from_article(fetcher: Fetcher, article_url: str) -> str | None:
    """Lấy zone id từ trang chi tiết khi trang category không chứa zone."""
    try:
        page = fetcher.get(article_url, encoding="utf-8")
    except FetchError:
        return None
    soup = BeautifulSoup(page.text, "lxml")
    for tag in soup.select("[data-zone]"):
        value = tag.get("data-zone")
        if value:
            return str(value)
    return None


def _page_url(site: str, category_url: str, page: int, zone_id: str | None) -> str | None:
    base = category_url.rstrip("/")
    if page == 1:
        return category_url
    if site == "vnexpress":
        return f"{base}-p{page}"
    if site == "tuoitre":
        if not zone_id:
            return None
        return f"https://tuoitre.vn/timeline/{zone_id}/trang-{page}.htm"
    if site == "dantri":
        base = re.sub(r"\.htm$", "", base, flags=re.IGNORECASE)
        return f"{base}/trang-{page}.htm"
    return None


def _article_pattern(site: str) -> re.Pattern[str]:
    return ARTICLE_PATTERNS.get(site, ARTICLE_PATTERN_GENERIC)


def _extract_articles(html: str, page_url: str, site: str) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    pattern = _article_pattern(site)
    host = urlparse(page_url).netloc.lower().removeprefix("www.")
    items: dict[str, dict[str, Any]] = {}

    for a in soup.find_all("a", href=True):
        href = absolutize(page_url, a.get("href"))
        if not href:
            continue
        href = _clean_url(href)
        parsed = urlparse(href)
        if parsed.netloc.lower().removeprefix("www.") != host:
            continue
        match = pattern.search(parsed.path)
        if not match:
            continue
        title = _text(a)
        existing = items.get(href)
        if existing is None:
            items[href] = {
                "url": href,
                "article_id": match.group(1),
                "title": title,
            }
        elif title and not existing["title"]:
            existing["title"] = title

    return list(items.values())


def _merge_articles(
    target: dict[str, dict[str, Any]], new_items: list[dict[str, Any]]
) -> int:
    added = 0
    for item in new_items:
        url = item["url"]
        existing = target.get(url)
        if existing is None:
            target[url] = item
            added += 1
        elif item.get("title") and not existing.get("title"):
            existing["title"] = item["title"]
    return added


def _category_title(html: str, url: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    for selector in ("h1.title-page", ".list__breadcrumb h1 a", "h1[data-slot='title']", "h1"):
        node = soup.select_one(selector)
        if isinstance(node, Tag):
            text = _text(node)
            if text:
                return text
    return urlparse(url).path


def discover_articles(
    category_url: str,
    *,
    fetcher: Fetcher | None = None,
    max_pages: int = 20,
    include_subcategories: bool = True,
) -> dict[str, Any]:
    """Liệt kê toàn bộ URL bài viết trong một category.

    ``max_pages=0`` nghĩa là đi đến hết (có chặn an toàn 500 trang).
    """
    fetcher = fetcher or Fetcher()
    site = _site(category_url)
    limit = MAX_PAGE_SAFETY if max_pages <= 0 else max_pages

    first = fetcher.get(category_url, encoding="utf-8")
    zone_id = _tuoitre_zone_id(first.text, first.final_url) if site == "tuoitre" else None
    title = _category_title(first.text, first.final_url)
    subcategories = _subcategories(first.text, first.final_url, site)

    articles: dict[str, dict[str, Any]] = {}
    page_urls: list[str] = [category_url]
    pages: list[dict[str, Any]] = []
    added = _merge_articles(articles, _extract_articles(first.text, first.final_url, site))

    # Trang category chính của Tuổi Trẻ không chứa zone id; lấy từ bài đầu tiên.
    if site == "tuoitre" and not zone_id and articles:
        zone_id = _tuoitre_zone_from_article(
            fetcher, next(iter(articles.values()))["url"]
        )

    pages.append({"page": 1, "url": category_url, "added": added, "total": len(articles)})

    stop_reason = "max_pages"
    error: str | None = None
    for page in range(2, limit + 1):
        url = _page_url(site, category_url, page, zone_id)
        if not url:
            stop_reason = "no_zone_id"
            break
        try:
            result = fetcher.get(url, encoding="utf-8")
        except FetchError as exc:
            message = str(exc)
            if "404" in message:
                stop_reason = "end_of_pages"
            elif "429" in message:
                stop_reason = "rate_limited"
            else:
                stop_reason = "http_error"
            error = message
            break

        final = _clean_url(result.final_url)
        expected = _clean_url(url)
        if final != expected:
            stop_reason = "redirect"
            break

        page_urls.append(url)
        added = _merge_articles(articles, _extract_articles(result.text, final, site))
        pages.append({"page": page, "url": url, "added": added, "total": len(articles)})
        if added == 0:
            stop_reason = "no_new_articles"
            break
    else:
        stop_reason = "max_pages"

    return {
        "site": site,
        "category": {
            "name": title,
            "url": category_url,
            "zone_id": zone_id,
            "subcategories": subcategories if include_subcategories else [],
        },
        "articles": list(articles.values()),
        "count": len(articles),
        "pages_fetched": len(pages),
        "page_urls": page_urls,
        "pages": pages,
        "exhausted": stop_reason
        in {"no_new_articles", "http_error", "end_of_pages", "redirect"},
        "stop_reason": stop_reason,
        "error": error,
    }
