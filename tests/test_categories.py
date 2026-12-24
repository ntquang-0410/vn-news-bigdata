"""Test nhận diện category và URL bài viết."""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from crawler.categories import (
    _extract_articles,
    _page_url,
    _tuoitre_zone_id,
    discover_articles,
)
from crawler.fetcher import FetchError


class FakeFetcher:
    def __init__(self, pages: dict[str, str]):
        self.pages = pages
        self.calls: list[str] = []

    def get(self, url: str, *, encoding: str | None = None):
        self.calls.append(url)
        if url not in self.pages:
            raise FetchError(f"GET {url} trả về HTTP 404 (mong đợi (200,))")
        return SimpleNamespace(
            text=self.pages[url],
            final_url=url,
            fetched_at="2026-12-14T00:00:00+00:00",
        )


VN_HTML = """<html><body>
<a href="/bai-mot-5155001.html"><img src="x"></a>
<a href="/bai-mot-5155001.html">Bài một</a>
<a href="/bai-hai-5155002.html#box_comment_vne">Bài hai</a>
<a href="/giao-duc/tin-tuc">Tin tức</a>
<a href="https://example.com/bai-ngoai-5155003.html">Ngoài site</a>
</body></html>"""


class ExtractArticleTest(unittest.TestCase):
    def test_vnexpress_filter_dedupe_and_title(self) -> None:
        items = _extract_articles(VN_HTML, "https://vnexpress.net/giao-duc", "vnexpress")
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]["url"], "https://vnexpress.net/bai-mot-5155001.html")
        self.assertEqual(items[0]["title"], "Bài một")
        self.assertEqual(items[1]["article_id"], "5155002")

    def test_page_urls(self) -> None:
        self.assertEqual(
            _page_url("vnexpress", "https://vnexpress.net/giao-duc", 3, None),
            "https://vnexpress.net/giao-duc-p3",
        )
        self.assertEqual(
            _page_url("tuoitre", "https://tuoitre.vn/cong-nghe.htm", 2, "200029"),
            "https://tuoitre.vn/timeline/200029/trang-2.htm",
        )
        self.assertEqual(
            _page_url("dantri", "https://dantri.com.vn/cong-nghe.htm", 2, None),
            "https://dantri.com.vn/cong-nghe/trang-2.htm",
        )

    def test_tuoirte_zone_from_breadcrumb(self) -> None:
        html = """
        <nav class="list__breadcrumb">
          <h1><a href="/cong-nghe.htm">Công nghệ</a></h1>
          <ul class="sub-category">
            <li data-zoneid="200064"><a href="/cong-nghe/thiet-bi.htm">Thiết bị</a></li>
          </ul>
        </nav>"""
        self.assertEqual(
            _tuoitre_zone_id(html, "https://tuoitre.vn/cong-nghe/thiet-bi.htm"),
            "200064",
        )

    def test_discover_tuoirte_with_zone_fallback(self) -> None:
        category = "https://tuoitre.vn/cong-nghe.htm"
        article1 = "https://tuoitre.vn/bai-mot-10026121413153975.htm"
        article2 = "https://tuoitre.vn/bai-hai-10026121413153976.htm"
        article3 = "https://tuoitre.vn/bai-ba-10026121413153977.htm"
        pages = {
            category: f'<html><body><a href="{article1}">Một</a>'
            f'<a href="{article2}">Hai</a></body></html>',
            article1: '<html><body><a data-zone="200029" href="#">x</a></body></html>',
            "https://tuoitre.vn/timeline/200029/trang-2.htm": f'<article><a href="{article3}">Ba</a></article>',
            "https://tuoitre.vn/timeline/200029/trang-3.htm": "<html></html>",
        }
        fetcher = FakeFetcher(pages)
        result = discover_articles(category, fetcher=fetcher, max_pages=5)
        self.assertEqual(result["site"], "tuoitre")
        self.assertEqual(result["category"]["zone_id"], "200029")
        self.assertEqual(result["count"], 3)
        self.assertEqual(result["pages_fetched"], 3)
        self.assertEqual(result["stop_reason"], "no_new_articles")


if __name__ == "__main__":
    unittest.main()
