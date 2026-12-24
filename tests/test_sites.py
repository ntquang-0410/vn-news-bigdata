"""Test adapter cho Tuổi Trẻ / Dân trí."""

from __future__ import annotations

import unittest

from crawler.extractor import extract_page
from crawler.sites import get_site_config


class SiteConfigTest(unittest.TestCase):
    def test_detect(self) -> None:
        self.assertEqual(
            get_site_config("https://vnexpress.net/a-1234567.html").name, "vnexpress"
        )
        self.assertEqual(
            get_site_config("https://tuoitre.vn/a-10026121413153975.htm").name,
            "tuoitre",
        )
        self.assertEqual(
            get_site_config(
                "https://dantri.com.vn/cong-nghe/a-20261206223104650.htm"
            ).name,
            "dantri",
        )
        self.assertEqual(get_site_config("https://example.com/a").name, "generic")


TUOITRE_HTML = """<html lang="vi"><head>
<meta name="keywords" content="AI, an toàn">
<meta name="author" content="TUOI TRE ONLINE">
<meta property="article:author" content="https://tuoitre.vn/tac-gia/a-1.htm">
<meta property="og:site_name" content="TUOI TRE ONLINE">
<script type="application/ld+json">
{"@type":"NewsArticle","headline":"Bài Tuổi Trẻ",
"datePublished":"2026-12-14T13:42:00+07:00","author":{"@type":"Person","name":"TẤN NGHI"}}
</script></head><body>
<div class="detail-cate"><a href="/cong-nghe.htm">Công nghệ</a></div>
<time data-role="publishdate" datetime="2026-12-14T13:42:00+07:00">14/12/2026</time>
<h1 class="detail-title">Bài Tuổi Trẻ</h1>
<div class="detail-author"><div class="author-info"><a class="name" href="/tac-gia/a-1.htm">TẤN NGHI</a></div></div>
<p class="detail-sapo">Sapo Tuổi Trẻ.</p>
<div class="detail-content" data-role="content">
  <figure type="Photo"><div><img src="https://cdn/a.jpg"></div>
    <figcaption class="PhotoCMS_Caption">Ảnh: <em>REUTERS</em></figcaption></figure>
  <p>Đoạn một.</p>
  <h2>Mục hai</h2>
  <div type="RelatedNewsBox"><ul>
    <li data-url="/tin-a-1001.htm" data-title="Tin A" data-date="01/12/2026"></li>
  </ul></div>
  <p>Đoạn hai.</p>
</div></body></html>"""

DANTRI_HTML = """<html lang="vi"><head>
<meta name="author" content="Dân trí">
<meta property="og:site_name" content="Báo điện tử Dân trí">
<meta name="keywords" content="Meta, AI">
<script type="application/ld+json">
{"@type":"NewsArticle","headline":"Bài Dân trí",
"datePublished":"2026-12-07T22:18:19+07:00","author":{"@type":"Person","name":"Đoàn Thủy"}}
</script></head><body>
<article id="articleContent">
  <h1 data-slot="title">Bài Dân trí</h1>
  <a rel="author" href="/tac-gia/doan-thuy-3431.htm">Đoàn Thủy</a>
  <h2 data-slot="sapo">Sapo Dân trí.</h2>
  <div data-slot="content">
    <p><strong>Tiêu đề phụ</strong></p>
    <p>Đoạn nội dung.</p>
    <figure class="image"><img data-original="https://cdn/a.webp" data-src="https://cdn/a-small.webp" src="data:image/svg+xml,x">
      <figcaption><p>Chú thích (Ảnh: Pymnts).</p></figcaption></figure>
    <div data-slot="ads-in-content"></div>
  </div>
  <div data-slot="source">Theo <strong>www.reuters.com</strong></div>
</article>
<section><h3>Tags:</h3><ul>
  <li><a href="/tim-kiem/meta.htm">Meta</a></li>
  <li><a href="/tim-kiem/ai.htm">AI</a></li>
</ul></section>
</body></html>"""


class TuoiTreAdapterTest(unittest.TestCase):
    def setUp(self) -> None:
        self.data = extract_page(
            TUOITRE_HTML,
            "https://tuoitre.vn/bai-10026121413153975.htm",
        )
        self.article = self.data["article"]

    def test_identity(self) -> None:
        self.assertEqual(self.data["source"]["site_name"], "tuoitre")
        self.assertEqual(self.data["source"]["article_id"], "10026121413153975")
        self.assertEqual(self.article["authors"], ["TẤN NGHI"])
        self.assertEqual(self.article["publisher"], "TUOI TRE ONLINE")
        self.assertEqual(self.article["section"], [{"text": "Công nghệ", "href": "https://tuoitre.vn/cong-nghe.htm"}])

    def test_blocks_and_related(self) -> None:
        types = [b["type"] for b in self.article["blocks"]]
        self.assertEqual(
            types, ["title", "sapo", "image", "paragraph", "heading", "related", "paragraph"]
        )
        related = self.article["related_boxes"][0]
        self.assertEqual(related["items"][0]["title"], "Tin A")
        self.assertEqual(
            related["items"][0]["href"], "https://tuoitre.vn/tin-a-1001.htm"
        )
        self.assertEqual(self.article["images"][0]["credit"], "REUTERS")


class DanTriAdapterTest(unittest.TestCase):
    def setUp(self) -> None:
        self.data = extract_page(
            DANTRI_HTML,
            "https://dantri.com.vn/cong-nghe/bai-20261206223104650.htm",
        )
        self.article = self.data["article"]

    def test_identity(self) -> None:
        self.assertEqual(self.data["source"]["site_name"], "dantri")
        self.assertEqual(self.data["source"]["article_id"], "20261206223104650")
        self.assertEqual(self.article["authors"], ["Đoàn Thủy"])
        self.assertEqual(self.article["tags"], ["Meta", "AI"])

    def test_blocks(self) -> None:
        types = [b["type"] for b in self.article["blocks"]]
        self.assertEqual(
            types, ["title", "sapo", "heading", "paragraph", "image", "source"]
        )
        image = self.article["images"][0]
        self.assertEqual(image["src"], "https://cdn/a-small.webp")
        self.assertEqual(image["original_src"], "https://cdn/a.webp")
        self.assertEqual(image["width"], None)
        self.assertEqual(image["credit"], "Pymnts")
        self.assertEqual(self.article["source_note"]["text"], "Theo www.reuters.com")
        self.assertEqual(self.article["source_note"]["links"], [])


if __name__ == "__main__":
    unittest.main()
