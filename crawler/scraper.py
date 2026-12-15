"""Tầng thu thập bất đồng bộ cho crawler Lakehouse.

Chức năng:
- Tải RSS, Sitemap XML và trang category (phân trang) bất đồng bộ.
- Tải ``raw_html`` bài viết với rate-limit 2 request/giây/domain, timeout 15s,
  retry exponential backoff tối đa 3 lần.
- Sinh record đúng schema 9 trường chuẩn.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import xml.etree.ElementTree as ET
from collections import deque
from typing import Any, AsyncIterator, Iterable
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

import feedparser
import httpx
from bs4 import BeautifulSoup, Tag
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

try:
    from .config import (
        FETCH_CONCURRENCY,
        REQUEST_RATE_PER_DOMAIN,
        REQUEST_RETRIES,
        REQUEST_TIMEOUT,
        RSSFeed,
        SourceConfig,
        now_vn_iso,
    )
except ImportError:  # chạy trực tiếp main.py trong container
    from config import (  # type: ignore[no-redef]
        FETCH_CONCURRENCY,
        REQUEST_RATE_PER_DOMAIN,
        REQUEST_RETRIES,
        REQUEST_TIMEOUT,
        RSSFeed,
        SourceConfig,
        now_vn_iso,
    )

logger = logging.getLogger("crawler.scraper")

BROWSER_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
DEFAULT_HEADERS = {
    "User-Agent": BROWSER_UA,
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "application/rss+xml,application/atom+xml,*/*;q=0.8"
    ),
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
}

TRACKING_PARAMS = {
    "fbclid",
    "gclid",
    "yclid",
    "msclkid",
    "mc_cid",
    "mc_eid",
    "_ga",
    "_gl",
    "igshid",
    "ref_src",
    "ref_url",
}
TRACKING_PREFIXES = ("utm_",)

_TITLE_SUFFIX_RE = re.compile(
    r"\s*[-|–—]\s*(Báo\s+)?(VnExpress|Tuổi Trẻ|Tuoi Tre|Dân trí|Dân Trí|Dan Tri).*$",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Tiện ích URL / schema
# ---------------------------------------------------------------------------


def clean_url(url: str) -> str:
    """Chuẩn hoá URL và loại bỏ query tracking (utm_*, fbclid, ...)."""
    raw = (url or "").strip()
    if not raw:
        return ""
    parsed = urlparse(raw)
    scheme = parsed.scheme.lower()
    if scheme in {"http", "https"}:
        scheme = "https"
    netloc = parsed.netloc.lower()
    if netloc.startswith("www."):
        netloc = netloc[4:]
    if (scheme == "https" and netloc.endswith(":443")) or (
        scheme == "http" and netloc.endswith(":80")
    ):
        netloc = netloc.rsplit(":", 1)[0]
    query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    kept = [
        (key, value)
        for key, value in query_pairs
        if key.lower() not in TRACKING_PARAMS
        and not key.lower().startswith(TRACKING_PREFIXES)
    ]
    query = urlencode(kept, doseq=True)
    path = parsed.path or "/"
    return urlunparse((scheme, netloc, path, "", query, ""))


def article_id_for(url: str) -> str:
    """SHA-256 của URL đã chuẩn hoá."""
    return hashlib.sha256(clean_url(url).encode("utf-8")).hexdigest()


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text).strip()
    return re.sub(r"\s+([,.;:!?])", r"\1", text)


def category_from_url(source: str, url: str) -> str:
    segments = [p for p in urlparse(url).path.split("/") if p]
    if len(segments) >= 2:
        return segments[0]
    return "unknown"


def extract_title_from_html(html: str) -> str:
    soup = BeautifulSoup(html, "lxml")
    for selector in (
        "h1.title-detail",
        "h1.detail-title",
        "h1[data-slot='title']",
        "article h1",
        "h1",
    ):
        node = soup.select_one(selector)
        if isinstance(node, Tag):
            text = clean_text(node.get_text(" ", strip=True))
            if text:
                return text
    for selector in ("meta[property='og:title']", "meta[name='title']"):
        node = soup.select_one(selector)
        if isinstance(node, Tag) and node.get("content"):
            return clean_text(node.get("content"))
    if soup.title:
        return _TITLE_SUFFIX_RE.sub("", clean_text(soup.title.get_text(" ", strip=True)))
    return ""


def _clean_title(title: str) -> str:
    text = clean_text(title)
    return _TITLE_SUFFIX_RE.sub("", text).strip() if text else ""


# ---------------------------------------------------------------------------
# Rate limiter theo domain
# ---------------------------------------------------------------------------


class DomainRateLimiter:
    """Giới hạn tối đa ``rate`` request/giây cho mỗi domain.

    Dùng ``asyncio.Semaphore`` để giới hạn số request đồng thời mỗi domain và
    một lock để giãn cách thời điểm bắt đầu request (1/rate giây/request).
    """

    def __init__(self, rate: float = REQUEST_RATE_PER_DOMAIN, concurrency: int = 2):
        self.rate = max(0.1, float(rate))
        self.min_interval = 1.0 / self.rate
        self.concurrency = max(1, int(concurrency))
        self._semaphores: dict[str, asyncio.Semaphore] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._next_allowed: dict[str, float] = {}

    def _state(self, domain: str) -> tuple[asyncio.Semaphore, asyncio.Lock]:
        sem = self._semaphores.get(domain)
        if sem is None:
            sem = asyncio.Semaphore(self.concurrency)
            self._semaphores[domain] = sem
        lock = self._locks.get(domain)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[domain] = lock
        return sem, lock

    async def acquire(self, url: str) -> asyncio.Semaphore:
        domain = urlparse(url).netloc.lower().removeprefix("www.")
        sem, lock = self._state(domain)
        await sem.acquire()
        try:
            async with lock:
                loop = asyncio.get_running_loop()
                now = loop.time()
                wait = self._next_allowed.get(domain, 0.0) - now
                if wait > 0:
                    await asyncio.sleep(wait)
                self._next_allowed[domain] = loop.time() + self.min_interval
        except BaseException:
            sem.release()
            raise
        return sem


# ---------------------------------------------------------------------------
# HTTP client + retry
# ---------------------------------------------------------------------------


class RetryableHTTPError(RuntimeError):
    pass


class PermanentHTTPError(RuntimeError):
    pass


class NewsScraper:
    def __init__(
        self,
        *,
        rate_per_domain: float = REQUEST_RATE_PER_DOMAIN,
        timeout: float = REQUEST_TIMEOUT,
        retries: int = REQUEST_RETRIES,
        max_connections: int = 30,
    ) -> None:
        self.retries = max(0, int(retries))
        self.rate_limiter = DomainRateLimiter(rate=rate_per_domain, concurrency=2)
        self.client = httpx.AsyncClient(
            headers=DEFAULT_HEADERS,
            timeout=httpx.Timeout(timeout),
            follow_redirects=True,
            limits=httpx.Limits(
                max_connections=max_connections, max_keepalive_connections=10
            ),
        )

    async def __aenter__(self) -> "NewsScraper":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self.client.aclose()

    async def _request(self, url: str) -> httpx.Response:
        async def _do() -> httpx.Response:
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(self.retries + 1),
                wait=wait_exponential(multiplier=1, min=1, max=10),
                retry=retry_if_exception_type(
                    (RetryableHTTPError, httpx.RequestError, httpx.TimeoutException)
                ),
                reraise=True,
            ):
                with attempt:
                    sem = await self.rate_limiter.acquire(url)
                    try:
                        response = await self.client.get(url)
                    finally:
                        sem.release()
                    if response.status_code == 429 or response.status_code >= 500:
                        retry_after = response.headers.get("Retry-After", "")
                        if retry_after.isdigit():
                            await asyncio.sleep(min(int(retry_after), 10))
                        raise RetryableHTTPError(
                            f"HTTP {response.status_code} khi tải {url}"
                        )
                    if response.status_code >= 400:
                        raise PermanentHTTPError(
                            f"HTTP {response.status_code} khi tải {url}"
                        )
                    return response

        return await _do()

    def _decode(self, response: httpx.Response) -> str:
        encoding = response.encoding or "utf-8"
        if encoding.lower() in {"iso-8859-1", "ascii"}:
            encoding = "utf-8"
        try:
            return response.content.decode(encoding, errors="replace")
        except LookupError:
            return response.content.decode("utf-8", errors="replace")

    async def fetch_bytes(self, url: str) -> bytes:
        response = await self._request(url)
        return response.content

    async def fetch_text(self, url: str) -> str:
        response = await self._request(url)
        return self._decode(response)

    # ------------------------------------------------------------------
    # RSS
    # ------------------------------------------------------------------

    async def fetch_rss(self, feed: RSSFeed) -> list[dict[str, Any]]:
        content = await self.fetch_bytes(feed.url)
        parsed = feedparser.parse(content)
        items: list[dict[str, Any]] = []
        for entry in parsed.entries:
            link = clean_url(entry.get("link") or entry.get("id") or "")
            if not link:
                continue
            published = (
                entry.get("published")
                or entry.get("updated")
                or entry.get("pubDate")
                or ""
            )
            title = _clean_title(entry.get("title", ""))
            items.append(
                {
                    "url": link,
                    "source": feed.source,
                    "title": title,
                    "published_at_raw": clean_text(published),
                    "category_raw": feed.category,
                    "ingest_mode": "rss",
                }
            )
        if parsed.bozo and not items:
            logger.warning("RSS không hợp lệ hoặc rỗng: %s (%s)", feed.url, parsed.bozo_exception)
        logger.info("RSS %s -> %d entry", feed.url, len(items))
        return items

    # ------------------------------------------------------------------
    # Bài viết chi tiết
    # ------------------------------------------------------------------

    async def fetch_article(self, item: dict[str, Any]) -> dict[str, Any]:
        url = clean_url(str(item.get("url", "")))
        if not url:
            raise ValueError("Item thiếu url")
        html = await self.fetch_text(url)
        title = _clean_title(str(item.get("title") or ""))
        if not title:
            title = extract_title_from_html(html)
        source = str(item.get("source", ""))
        category = clean_text(item.get("category_raw")) or category_from_url(source, url)
        record = {
            "article_id": article_id_for(url),
            "url": url,
            "source": source,
            "title": title,
            "published_at_raw": clean_text(item.get("published_at_raw", "")),
            "category_raw": category,
            "raw_html": html,
            "crawled_at": now_vn_iso(),
            "ingest_mode": str(item.get("ingest_mode", "backfill")),
        }
        return {key: str(record[key]) for key in record}

    async def fetch_articles(
        self,
        items: Iterable[dict[str, Any]],
        *,
        concurrency: int = FETCH_CONCURRENCY,
    ) -> AsyncIterator[tuple[dict[str, Any] | None, dict[str, Any] | None]]:
        """Tải nhiều bài song song, yield (record, error_item) theo thứ tự hoàn tất."""
        item_list = list(items)
        if not item_list:
            return
        semaphore = asyncio.Semaphore(max(1, concurrency))

        async def worker(item: dict[str, Any]):
            async with semaphore:
                try:
                    record = await self.fetch_article(item)
                    return record, None
                except Exception as exc:  # noqa: BLE001 - ghi log và tiếp tục
                    failed = dict(item)
                    failed["error"] = str(exc)
                    return None, failed

        tasks = [asyncio.create_task(worker(item)) for item in item_list]
        try:
            for future in asyncio.as_completed(tasks):
                yield await future
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()

    # ------------------------------------------------------------------
    # Sitemap
    # ------------------------------------------------------------------

    async def discover_sitemap_urls(
        self, source_config: SourceConfig, limit: int
    ) -> list[dict[str, Any]]:
        collected: dict[str, dict[str, Any]] = {}
        for sitemap_url in source_config.sitemaps:
            if len(collected) >= limit:
                break
            try:
                text = await self.fetch_text(sitemap_url)
                kind, entries = parse_sitemap_xml(text)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Không đọc được sitemap %s: %s", sitemap_url, exc)
                continue

            if kind == "index":
                children = [
                    loc
                    for loc in entries
                    if loc
                    and (
                        source_config.sitemap_child_pattern is None
                        or source_config.sitemap_child_pattern.search(loc)
                    )
                ]
                logger.info(
                    "Sitemap index %s -> %d child sitemap khớp mẫu",
                    sitemap_url,
                    len(children),
                )
                invalid_children = 0
                for child_url in children:
                    if len(collected) >= limit:
                        break
                    try:
                        child_text = await self.fetch_text(child_url)
                        child_kind, rows = parse_sitemap_xml(child_text)
                    except PermanentHTTPError as exc:
                        logger.debug("Bỏ qua child sitemap lỗi HTTP: %s", exc)
                        continue
                    except Exception as exc:  # noqa: BLE001
                        invalid_children += 1
                        logger.warning(
                            "Child sitemap không phải XML (%s): %s",
                            child_url,
                            exc,
                        )
                        if invalid_children >= 2:
                            logger.warning(
                                "Sitemap %s không dùng được (bị chặn/HTML), chuyển fallback",
                                source_config.source,
                            )
                            break
                        continue
                    if child_kind != "urlset":
                        continue
                    for row in rows:
                        if len(collected) >= limit:
                            break
                        meta = sitemap_row_to_item(row, source_config)
                        if meta and meta["url"] not in collected:
                            collected[meta["url"]] = meta
                if collected:
                    break
            elif kind == "urlset":
                for row in entries:
                    if len(collected) >= limit:
                        break
                    meta = sitemap_row_to_item(row, source_config)
                    if meta and meta["url"] not in collected:
                        collected[meta["url"]] = meta

        logger.info(
            "Sitemap %s: %d URL bài viết", source_config.source, len(collected)
        )
        return list(collected.values())

    # ------------------------------------------------------------------
    # Phân trang category (fallback / backfill)
    # ------------------------------------------------------------------

    async def discover_category_urls(
        self,
        source_config: SourceConfig,
        limit: int,
        *,
        max_pages_per_category: int = 20,
        exclude_urls: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        collected: dict[str, dict[str, Any]] = {}
        excluded = exclude_urls or set()
        queue: deque[tuple[str, str]] = deque(source_config.category_pages)
        visited_categories: set[str] = set()

        while queue and len(collected) < limit:
            category_name, category_url = queue.popleft()
            category_url = clean_url(category_url)
            if category_url in visited_categories:
                continue
            visited_categories.add(category_url)
            try:
                first_html = await self.fetch_text(category_url)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Không tải được category %s: %s", category_url, exc)
                continue

            soup = BeautifulSoup(first_html, "lxml")
            # VnExpress: lấy thêm category con từ nav-folder
            if source_config.source == "vnexpress":
                for a in soup.select("nav.nav-folder ul.ul-nav-folder.parent li a[href]"):
                    href = clean_url(urljoin(category_url, a.get("href", "")))
                    if (
                        href
                        and source_config.matches_host(href)
                        and href not in visited_categories
                        and len(visited_categories) + len(queue) < 160
                    ):
                        name = clean_text(a.get_text(" ", strip=True)) or category_name
                        queue.append((name, href))

            page_html = first_html
            page_url = category_url
            zone_id = (
                _tuoitre_zone_id(page_html, page_url)
                if source_config.pagination_style == "tuoitre"
                else None
            )
            for page in range(1, max_pages_per_category + 1):
                if len(collected) >= limit:
                    break
                if page > 1:
                    page_url = _category_page_url(
                        source_config.pagination_style,
                        category_url,
                        page,
                        zone_id,
                    )
                    if not page_url:
                        break
                    try:
                        page_html = await self.fetch_text(page_url)
                    except Exception as exc:  # noqa: BLE001
                        logger.debug("Dừng phân trang %s: %s", category_url, exc)
                        break

                new_on_page = 0
                page_new_items: list[dict[str, Any]] = []
                for meta in _extract_article_links(
                    page_html, page_url, source_config, category_name
                ):
                    url = meta["url"]
                    if url in collected or url in excluded:
                        continue
                    collected[url] = meta
                    page_new_items.append(meta)
                    new_on_page += 1
                    if len(collected) >= limit:
                        break

                # Tuổi Trẻ: nếu chưa có zone, lấy từ bài đầu tiên rồi mới phân trang
                if (
                    source_config.pagination_style == "tuoitre"
                    and not zone_id
                    and page == 1
                    and page_new_items
                ):
                    zone_id = await self._tuoitre_zone_from_article(
                        page_new_items[0]["url"]
                    )

                if page > 1 and new_on_page == 0:
                    break

        logger.info(
            "Pagination %s: %d URL bài viết", source_config.source, len(collected)
        )
        return list(collected.values())

    async def _tuoitre_zone_from_article(self, article_url: str) -> str | None:
        try:
            html = await self.fetch_text(article_url)
        except Exception:  # noqa: BLE001
            return None
        soup = BeautifulSoup(html, "lxml")
        for tag in soup.select("[data-zone]"):
            value = tag.get("data-zone")
            if value:
                return str(value)
        return None

    async def discover_backfill(
        self,
        source_config: SourceConfig,
        limit: int,
        *,
        max_pages_per_category: int | None = None,
    ) -> list[dict[str, Any]]:
        max_pages = max_pages_per_category or source_config.max_pages_per_category
        items = await self.discover_sitemap_urls(source_config, limit)
        if len(items) < limit:
            existing = {item["url"] for item in items}
            extra = await self.discover_category_urls(
                source_config,
                limit - len(items),
                max_pages_per_category=max_pages,
                exclude_urls=existing,
            )
            for item in extra:
                if item["url"] not in existing:
                    existing.add(item["url"])
                    items.append(item)
                    if len(items) >= limit:
                        break
        return items[:limit]


# ---------------------------------------------------------------------------
# Helper cho sitemap / pagination
# ---------------------------------------------------------------------------


def _localname(tag: str) -> str:
    return tag.rsplit("}", 1)[-1].lower()


def _child_text(node: ET.Element, name: str) -> str:
    for child in node:
        if _localname(child.tag) == name:
            return (child.text or "").strip()
    return ""


def parse_sitemap_xml(text: str) -> tuple[str, list[Any]]:
    """Parse sitemap index/urlset. Trả về ("index", [loc]) hoặc ("urlset", [row])."""
    cleaned = text.lstrip("\ufeff \t\r\n")
    if not cleaned.startswith("<"):
        raise ValueError("Nội dung không phải XML")
    head = cleaned[:300].lower()
    if "<html" in head or "<!doctype html" in head:
        raise ValueError("Nội dung là HTML, không phải sitemap XML")
    root = ET.fromstring(cleaned)
    kind = _localname(root.tag)
    if kind == "sitemapindex":
        locs: list[str] = []
        for node in root:
            if _localname(node.tag) != "sitemap":
                continue
            loc = _child_text(node, "loc")
            if loc:
                locs.append(loc)
        return "index", locs
    if kind == "urlset":
        rows: list[dict[str, str]] = []
        for node in root:
            if _localname(node.tag) != "url":
                continue
            loc = _child_text(node, "loc")
            if not loc:
                continue
            rows.append(
                {
                    "loc": loc,
                    "lastmod": _child_text(node, "lastmod"),
                    "publication_date": _child_text(node, "publication_date"),
                    "title": _child_text(node, "title"),
                }
            )
        return "urlset", rows
    raise ValueError(f"Loại XML không hỗ trợ: {kind}")


def sitemap_row_to_item(
    row: dict[str, str], source_config: SourceConfig
) -> dict[str, Any] | None:
    url = clean_url(row.get("loc", ""))
    if not url or not source_config.matches_article(url):
        return None
    published = row.get("publication_date") or row.get("lastmod") or ""
    return {
        "url": url,
        "source": source_config.source,
        "title": _clean_title(row.get("title", "")),
        "published_at_raw": clean_text(published),
        "category_raw": category_from_url(source_config.source, url),
        "ingest_mode": "backfill",
    }


def _extract_article_links(
    html: str,
    page_url: str,
    source_config: SourceConfig,
    category_name: str,
) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "lxml")
    found: dict[str, dict[str, Any]] = {}
    for a in soup.find_all("a", href=True):
        href = clean_url(urljoin(page_url, a.get("href", "")))
        if not href or not source_config.matches_article(href):
            continue
        title = _clean_title(a.get_text(" ", strip=True))
        existing = found.get(href)
        if existing is None:
            found[href] = {
                "url": href,
                "source": source_config.source,
                "title": title,
                "published_at_raw": "",
                "category_raw": clean_text(category_name)
                or category_from_url(source_config.source, href),
                "ingest_mode": "backfill",
            }
        elif title and not existing["title"]:
            existing["title"] = title
    return list(found.values())


def _tuoitre_zone_id(html: str, page_url: str) -> str | None:
    soup = BeautifulSoup(html, "lxml")
    path = urlparse(page_url).path.rstrip("/")
    for li in soup.select(".list__breadcrumb li[data-zoneid]"):
        a = li.find("a", href=True)
        if not isinstance(a, Tag):
            continue
        href = clean_url(urljoin(page_url, a.get("href", "")))
        if href and urlparse(href).path.rstrip("/") == path:
            value = li.get("data-zoneid")
            if value:
                return str(value)
    for tag in soup.select("[data-zone]"):
        value = tag.get("data-zone")
        if value:
            return str(value)
    return None


def _category_page_url(
    style: str, category_url: str, page: int, zone_id: str | None
) -> str | None:
    base = category_url.rstrip("/")
    if page == 1:
        return category_url
    if style == "vnexpress":
        return f"{base}-p{page}"
    if style == "tuoitre":
        if not zone_id:
            return None
        return f"https://tuoitre.vn/timeline/{zone_id}/trang-{page}.htm"
    if style == "dantri":
        base = re.sub(r"\.htm$", "", base, flags=re.IGNORECASE)
        return f"{base}/trang-{page}.htm"
    return None
