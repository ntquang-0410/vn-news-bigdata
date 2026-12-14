"""Smoke test cho extractor, không cần mạng."""

from __future__ import annotations

import unittest

from crawler.extractor import blocks_to_markdown, extract_page
from crawler.utils import parse_datetime

HTML = """<!DOCTYPE html>
<html lang="vi"><head>
<meta charset="utf-8">
<title>Tiêu đề - VnExpress</title>
<meta name="tt_article_id" content="123">
<meta name="pubdate" content="2026-12-14T06:39:50+07:00">
<meta name="its_tag" content="KPI, giáo viên">
<meta name="keywords" content="KPI, TP HCM">
<meta property="og:title" content="Tiêu đề">
<meta property="og:image" content="https://cdn.example/og.jpg">
<script type="application/ld+json">
{"@context":"https://schema.org","@graph":[{"@type":"NewsArticle",
"headline":"Tiêu đề","datePublished":"2026-12-14T06:39:50+07:00",
"articleSection":["Giáo dục"]}]}
</script>
</head><body>
<ul class="breadcrumb"><li><a href="/giao-duc">Giáo dục</a></li></ul>
<div class="header-content"><span class="date">Thứ hai, 14/12/2026, 06:39 (GMT+7)</span></div>
<article class="fck_detail">
<h1 class="title-detail">Tiêu đề bài báo</h1>
<p class="description"><span class="location-stamp">Hà Nội</span>Mô tả ngắn.</p>
<p class="Normal">Đoạn một có <a href="/lien-quan">link</a>.</p>
<figure class="tplCaption">
<meta itemprop="width" content="100">
<div class="fig-picture"><img data-src="https://cdn.example/a.png" alt="chú thích"></div>
<figcaption><p class="Image">Ảnh: <em>Nguyễn Văn A</em></p></figcaption>
</figure>
<table><tr><th>A</th><th>B</th></tr><tr><td>1</td><td>2</td></tr></table>
<ul><li>Một</li><li>Hai</li></ul>
<blockquote>Trích dẫn.</blockquote>
</article>
<script>
dataLayer.push({'articleId': '123', 'articleTopic': 'Chủ đề, có phẩy', 'articleTags': 'KPI, TP HCM'});
</script>
</body></html>"""

URL = "https://vnexpress.net/bai-viet-123.html"


class ExtractorTest(unittest.TestCase):
    def setUp(self) -> None:
        self.data = extract_page(HTML, URL)

    def test_identity_and_dates(self) -> None:
        self.assertEqual(self.data["source"]["article_id"], "123")
        self.assertEqual(self.data["source"]["language"], "vi")
        self.assertEqual(
            self.data["article"]["published_at"]["iso"], "2026-12-14T06:39:50+07:00"
        )
        self.assertEqual(self.data["article"]["visible_date"]["raw"][:6], "Thứ ha")

    def test_meta_and_tags(self) -> None:
        lookup = self.data["meta"]["lookup"]
        self.assertEqual(lookup["tt_article_id"], "123")
        self.assertEqual(self.data["meta"]["open_graph"]["og:title"], "Tiêu đề")
        self.assertEqual(
            self.data["article"]["tags"], ["KPI", "giáo viên", "TP HCM"]
        )

    def test_datalayer(self) -> None:
        values = self.data["datalayer"]["values"]
        self.assertEqual(values["articleId"], "123")
        self.assertEqual(values["articleTags"], "KPI, TP HCM")

    def test_blocks(self) -> None:
        article = self.data["article"]
        self.assertEqual(article["title"], "Tiêu đề bài báo")
        self.assertEqual(article["sapo"], "Hà Nội Mô tả ngắn.")
        self.assertEqual(article["location_stamp"], "Hà Nội")
        types = [b["type"] for b in article["blocks"]]
        self.assertEqual(
            types,
            ["title", "sapo", "paragraph", "image", "table", "list", "quote"],
        )
        image = article["images"][0]
        self.assertEqual(image["src"], "https://cdn.example/a.png")
        self.assertEqual(image["credit"], "Nguyễn Văn A")
        self.assertEqual(image["width"], "100")
        self.assertEqual(article["tables"][0]["rows"], [["A", "B"], ["1", "2"]])
        self.assertEqual(article["stats"]["images"], 1)

    def test_links_and_lists(self) -> None:
        article = self.data["article"]
        self.assertIn(
            {"text": "link", "href": "https://vnexpress.net/lien-quan"},
            article["links"],
        )
        list_block = next(b for b in article["blocks"] if b["type"] == "list")
        self.assertEqual([i["text"] for i in list_block["items"]], ["Một", "Hai"])

    def test_markdown(self) -> None:
        markdown = self.data["article"]["markdown"]
        self.assertIn("# Tiêu đề bài báo", markdown)
        self.assertIn("> Hà Nội Mô tả ngắn.", markdown)
        self.assertIn("| A | B |", markdown)
        self.assertIn("![Ảnh: Nguyễn Văn A](https://cdn.example/a.png)", markdown)

    def test_markdown_helper_empty(self) -> None:
        self.assertEqual(blocks_to_markdown([]), "\n")

    def test_parse_visible_date(self) -> None:
        info = parse_datetime("Thứ hai, 14/12/2026, 06:39 (GMT+7)")
        assert info is not None
        self.assertEqual(info["iso"], "2026-12-14T06:39:00+07:00")


if __name__ == "__main__":
    unittest.main()
