"""Test cho crawler Lakehouse (không cần Kafka/RustFS)."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pyarrow.parquet as pq

from crawler.config import SCHEMA_FIELDS, SOURCE_CONFIGS, get_source_config
from crawler.main import _per_source_limits, _rss_round
from crawler.scraper import (
    _category_page_url,
    _extract_article_links,
    article_id_for,
    clean_url,
    extract_title_from_html,
    parse_sitemap_xml,
    sitemap_row_to_item,
)
from crawler.storage import (
    SeenStore,
    upload_backfill_batch,
    write_parquet,
)


class UrlUtilsTest(unittest.TestCase):
    def test_clean_url_strips_tracking(self) -> None:
        url = (
            "http://www.VnExpress.net/bai-viet-5155533.html?"
            "utm_source=facebook&utm_medium=social&id=5&fbclid=abc#box_comment"
        )
        self.assertEqual(
            clean_url(url), "https://vnexpress.net/bai-viet-5155533.html?id=5"
        )

    def test_article_id_is_sha256_of_clean_url(self) -> None:
        url = "https://dantri.com.vn/cong-nghe/a-20261206223104650.htm?utm_source=x"
        article_id = article_id_for(url)
        self.assertEqual(len(article_id), 64)
        self.assertEqual(article_id, article_id_for(clean_url(url)))

    def test_source_matching(self) -> None:
        vn = get_source_config("vnexpress")
        self.assertTrue(vn.matches_article("https://vnexpress.net/a-5155533.html"))
        self.assertFalse(vn.matches_article("https://vnexpress.net/giao-duc"))
        self.assertEqual(
            {s for s in SOURCE_CONFIGS}, {"vnexpress", "tuoitre", "dantri"}
        )

    def test_title_from_html(self) -> None:
        html = "<html><head><title>ABC - VnExpress</title></head><body><h1>Tiêu đề</h1></body></html>"
        self.assertEqual(extract_title_from_html(html), "Tiêu đề")


class SitemapTest(unittest.TestCase):
    def test_parse_index(self) -> None:
        xml = (
            '<?xml version="1.0"?><sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            "<sitemap><loc>https://tuoitre.vn/StaticSitemaps/sitemaps-2026-12-1-5.xml</loc></sitemap>"
            "</sitemapindex>"
        )
        kind, locs = parse_sitemap_xml(xml)
        self.assertEqual(kind, "index")
        self.assertEqual(locs, ["https://tuoitre.vn/StaticSitemaps/sitemaps-2026-12-1-5.xml"])

    def test_parse_urlset(self) -> None:
        xml = (
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" '
            'xmlns:news="http://www.google.com/schemas/sitemap-news/0.9">'
            "<url><loc>https://dantri.com.vn/cong-nghe/a-20261206223104650.htm</loc>"
            "<lastmod>2026-12-07T22:18:19+07:00</lastmod>"
            "<news:title>Tiêu đề</news:title></url></urlset>"
        )
        kind, rows = parse_sitemap_xml(xml)
        self.assertEqual(kind, "urlset")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["title"], "Tiêu đề")
        item = sitemap_row_to_item(rows[0], SOURCE_CONFIGS["dantri"])
        assert item is not None
        self.assertEqual(item["category_raw"], "cong-nghe")
        self.assertEqual(item["published_at_raw"], "2026-12-07T22:18:19+07:00")
        self.assertEqual(item["ingest_mode"], "backfill")

    def test_html_is_not_sitemap(self) -> None:
        with self.assertRaises(ValueError):
            parse_sitemap_xml("<!DOCTYPE html><html><body>x</body></html>")


class PaginationTest(unittest.TestCase):
    def test_page_urls(self) -> None:
        self.assertEqual(
            _category_page_url("vnexpress", "https://vnexpress.net/giao-duc", 2, None),
            "https://vnexpress.net/giao-duc-p2",
        )
        self.assertEqual(
            _category_page_url("tuoitre", "https://tuoitre.vn/cong-nghe.htm", 3, "200029"),
            "https://tuoitre.vn/timeline/200029/trang-3.htm",
        )
        self.assertEqual(
            _category_page_url("dantri", "https://dantri.com.vn/cong-nghe.htm", 2, None),
            "https://dantri.com.vn/cong-nghe/trang-2.htm",
        )

    def test_extract_links(self) -> None:
        html = (
            '<a href="/bai-mot-5155533.html?utm_source=x">Một</a>'
            '<a href="/bai-mot-5155533.html"><img></a>'
            '<a href="/giao-duc/tin-tuc">Category</a>'
        )
        items = _extract_article_links(
            html, "https://vnexpress.net/giao-duc", SOURCE_CONFIGS["vnexpress"], "Giáo dục"
        )
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["url"], "https://vnexpress.net/bai-mot-5155533.html")
        self.assertEqual(items[0]["title"], "Một")
        self.assertEqual(items[0]["category_raw"], "Giáo dục")


class StorageTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_seen_store(self) -> None:
        store = SeenStore(self.root / "state" / "seen.db")
        record = {
            "article_id": "a" * 64,
            "url": "https://vnexpress.net/x-1.html",
            "source": "vnexpress",
            "ingest_mode": "rss",
            "title": "X",
        }
        self.assertFalse(store.exists(record["article_id"]))
        self.assertEqual(store.mark_many([record]), 1)
        self.assertTrue(store.exists(record["article_id"]))
        self.assertEqual(store.count(source="vnexpress", mode="rss"), 1)
        self.assertEqual(store.count(source="dantri"), 0)
        self.assertEqual(store.seen_ids([record["article_id"], "b" * 64]), {record["article_id"]})
        store.mark(record)
        self.assertEqual(store.count(), 1)
        store.close()

    def test_write_parquet_schema(self) -> None:
        record = {
            "article_id": "a" * 64,
            "url": "https://vnexpress.net/x-1.html",
            "source": "vnexpress",
            "title": "Tiêu đề",
            "published_at_raw": "Mon, 14 Dec 2026 11:27:02 +0700",
            "category_raw": "Thời sự",
            "raw_html": "<html><body>Nội dung</body></html>",
            "crawled_at": "2026-12-15T10:00:00+07:00",
            "ingest_mode": "backfill",
        }
        path = write_parquet([record], self.root / "batch.parquet")
        table = pq.read_table(path)
        self.assertEqual(table.column_names, list(SCHEMA_FIELDS))
        self.assertTrue(all(str(t) == "string" for t in table.schema.types))
        self.assertEqual(
            pq.ParquetFile(path).metadata.row_group(0).column(0).compression,
            "SNAPPY",
        )
        df = pl.read_parquet(str(path))
        self.assertEqual(df.height, 1)
        self.assertEqual(df["raw_html"][0], record["raw_html"])

    def test_upload_backfill_batch(self) -> None:
        class FakeS3:
            def __init__(self) -> None:
                self.calls: list[tuple[str, str]] = []

            def upload_file(self, local_path, key):
                self.calls.append((str(local_path), key))
                return f"s3://lakehouse/{key}"

        fake = FakeS3()
        record = {field: "x" for field in SCHEMA_FIELDS}
        info = upload_backfill_batch(
            [record],
            source="vnexpress",
            batch_idx=1,
            run_ts="20261215_100000",
            s3=fake,  # type: ignore[arg-type]
            cache_dir=self.root / "cache",
        )
        self.assertEqual(
            info["s3_key"],
            "bronze/backfill/source=vnexpress/batch_20261215_100000_0001.parquet",
        )
        self.assertTrue(Path(info["local_path"]).exists())
        self.assertEqual(fake.calls[0][1], info["s3_key"])

    def test_per_source_limits(self) -> None:
        self.assertEqual(
            _per_source_limits(10, ["vnexpress", "tuoitre", "dantri"]),
            {"vnexpress": 4, "tuoitre": 3, "dantri": 3},
        )


class RssRoundTest(unittest.TestCase):
    def test_rss_round_dedupes_and_marks_seen(self) -> None:
        class FakeScraper:
            async def fetch_rss(self, feed):
                return [
                    {
                        "url": "https://vnexpress.net/a-5155001.html?utm_source=x",
                        "source": "vnexpress",
                        "title": "A",
                        "published_at_raw": "raw-date",
                        "category_raw": "Tin mới nhất",
                        "ingest_mode": "rss",
                    },
                    {
                        "url": "https://vnexpress.net/a-5155001.html",
                        "source": "vnexpress",
                        "title": "A",
                        "published_at_raw": "raw-date",
                        "category_raw": "Thể thao",
                        "ingest_mode": "rss",
                    },
                ]

            async def fetch_articles(self, items, concurrency=12):
                for item in items:
                    record = {
                        field: ""
                        for field in SCHEMA_FIELDS
                    }
                    record.update(
                        {
                            "article_id": article_id_for(item["url"]),
                            "url": item["url"],
                            "source": item["source"],
                            "title": item["title"],
                            "category_raw": item["category_raw"],
                            "ingest_mode": "rss",
                            "raw_html": "<html></html>",
                        }
                    )
                    yield record, None

        class FakeFuture:
            def get(self, timeout=None):
                return None

        class FakeProducer:
            def __init__(self) -> None:
                self.sent = 0

            def send(self, topic, key=None, value=None):
                self.sent += 1
                return FakeFuture()

            def flush(self, timeout=None):
                return None

        with tempfile.TemporaryDirectory() as tmp:
            store = SeenStore(Path(tmp) / "seen.db")
            producer = FakeProducer()
            feed = SimpleNamespace(url="https://vnexpress.net/rss/thoi-su.rss")
            sent, failed, feed_errors = asyncio.run(
                _rss_round(
                    FakeScraper(),  # type: ignore[arg-type]
                    [feed],
                    store,
                    producer,
                    "vn_news_raw",
                    4,
                )
            )
            self.assertEqual((sent, failed, feed_errors), (1, 0, 0))
            self.assertEqual(producer.sent, 1)
            self.assertEqual(store.count(source="vnexpress", mode="rss"), 1)
            # Chạy lại vòng nữa: không gửi trùng
            sent2, _, _ = asyncio.run(
                _rss_round(
                    FakeScraper(),  # type: ignore[arg-type]
                    [feed],
                    store,
                    producer,
                    "vn_news_raw",
                    4,
                )
            )
            self.assertEqual(sent2, 0)
            self.assertEqual(producer.sent, 1)
            store.close()


if __name__ == "__main__":
    unittest.main()
