"""Test gán bài báo vào category cào đầu tiên và partition category trên Drive."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from crawler.local_state import LocalSeenStore
from crawler.pipeline import crawl
from crawler.utils import category_slug_from_url
from scripts.sync_to_drive import organize_output, prune_uploaded_articles
from tests.test_sites import TUOITRE_HTML


class CategorySlugTest(unittest.TestCase):
    def test_slug_from_url_is_unique_for_subcategories(self) -> None:
        self.assertEqual(
            category_slug_from_url(
                "https://vnexpress.net/giao-duc/tin-tuc", "Tin tức"
            ),
            "giao-duc-tin-tuc",
        )
        self.assertEqual(
            category_slug_from_url(
                "https://vnexpress.net/suc-khoe/tin-tuc", "Tin tức"
            ),
            "suc-khoe-tin-tuc",
        )
        self.assertEqual(
            category_slug_from_url("https://tuoitre.vn/cong-nghe.htm", "Công nghệ"),
            "cong-nghe",
        )
        self.assertEqual(
            category_slug_from_url("https://vnexpress.net/", "Trang chủ"),
            "trang-chu",
        )


class CategoryStateTest(unittest.TestCase):
    def test_migrates_old_schema_and_keeps_first_category(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "state.db"
            conn = sqlite3.connect(db)
            conn.execute(
                """
                CREATE TABLE crawled_articles (
                    article_id TEXT PRIMARY KEY,
                    url TEXT,
                    source TEXT,
                    crawled_at TEXT
                )
                """
            )
            conn.execute(
                "INSERT INTO crawled_articles VALUES ('old1', 'https://x/old', 'vnexpress', 't0')"
            )
            conn.commit()
            conn.close()

            store = LocalSeenStore(db)
            # Cột mới được migrate và bài cũ vẫn còn.
            self.assertEqual(store.seen_ids(["old1"]), {"old1"})
            store.mark(
                {
                    "article_id": "old1",
                    "url": "https://x/old",
                    "source": "vnexpress",
                    "category_slug": "giao-duc-tin-tuc",
                    "category_name": "Tin tức",
                    "category_url": "https://vnexpress.net/giao-duc/tin-tuc",
                }
            )
            # Cào lại (nếu có) ở category khác không được ghi đè category đầu.
            store.mark(
                {
                    "article_id": "old1",
                    "url": "https://x/old",
                    "source": "vnexpress",
                    "category_slug": "suc-khoe-tin-tuc",
                    "category_name": "Tin tức",
                    "category_url": "https://vnexpress.net/suc-khoe/tin-tuc",
                }
            )
            store.close()

            conn = sqlite3.connect(db)
            row = conn.execute(
                "SELECT category_slug, category_name, category_url "
                "FROM crawled_articles WHERE article_id='old1'"
            ).fetchone()
            conn.close()
            self.assertEqual(row[0], "giao-duc-tin-tuc")
            self.assertEqual(row[1], "Tin tức")
            self.assertEqual(row[2], "https://vnexpress.net/giao-duc/tin-tuc")


class PipelineCategoryTest(unittest.TestCase):
    def test_crawl_writes_first_category_to_manifest_and_bundle(self) -> None:
        category = {
            "source": "tuoitre",
            "name": "Công nghệ",
            "slug": "cong-nghe",
            "url": "https://tuoitre.vn/cong-nghe.htm",
        }
        with tempfile.TemporaryDirectory() as tmp:
            manifest = crawl(
                "https://tuoitre.vn/bai-10026121413153975.htm",
                out_root=tmp,
                html=TUOITRE_HTML,
                get_comments=False,
                save_images=False,
                category=category,
            )
            self.assertEqual(manifest["category"], category)
            out_dir = Path(manifest["output_dir"])
            stored_manifest = json.loads((out_dir / "manifest.json").read_text())
            self.assertEqual(stored_manifest["category"], category)
            bundle = json.loads((out_dir / "article.json").read_text())
            self.assertEqual(bundle["category"], category)


class SyncCategoryPartitionTest(unittest.TestCase):
    def _write_article(
        self,
        root: Path,
        dirname: str,
        article_id: str,
        *,
        date: str,
        category: dict | None = None,
    ) -> None:
        d = root / dirname
        d.mkdir(parents=True)
        manifest = {
            "url": f"https://vnexpress.net/bai-{article_id}.html",
            "article_id": article_id,
            "title": f"Bài {article_id}",
            "article": {
                "published_at": {"iso": f"{date}T08:00:00+07:00"},
                "authors": ["A"],
                "tags": [],
                "stats": {},
            },
            "comments": {},
        }
        if category is not None:
            manifest["category"] = category
        (d / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False), encoding="utf-8"
        )
        (d / "article.json").write_text(
            json.dumps(
                {
                    "source": {
                        "site_name": "vnexpress",
                        "article_id": article_id,
                        "url": manifest["url"],
                    },
                    "article": {
                        "title": manifest["title"],
                        "published_at": manifest["article"]["published_at"],
                    },
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

    def test_organize_uses_category_partition_and_keeps_legacy_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            output = base / "output"
            staging = base / "staging"
            output.mkdir()
            self._write_article(
                output,
                "1001_bai-moi",
                "1001",
                date="2026-12-17",
                category={
                    "source": "vnexpress",
                    "name": "Tin tức",
                    "slug": "giao-duc-tin-tuc",
                    "url": "https://vnexpress.net/giao-duc/tin-tuc",
                },
            )
            self._write_article(
                output, "1002_bai-cu", "1002", date="2026-12-16"
            )

            manifest = organize_output(output, staging, max_articles=0)
            self.assertEqual(manifest["pending_article_count"], 2)

            new_path = (
                staging
                / "articles"
                / "source=vnexpress"
                / "category=giao-duc-tin-tuc"
                / "date=2026-12-17"
                / "1001_bai-moi"
                / "manifest.json"
            )
            old_path = (
                staging
                / "articles"
                / "source=vnexpress"
                / "date=2026-12-16"
                / "1002_bai-cu"
                / "manifest.json"
            )
            self.assertTrue(new_path.exists())
            self.assertTrue(old_path.exists())

            catalog = json.loads(
                (staging / "catalog" / "articles_index.json").read_text()
            )
            entries = {a["article_id"]: a for a in catalog["articles"]}
            self.assertEqual(entries["1001"]["category"], "giao-duc-tin-tuc")
            self.assertEqual(entries["1001"]["category_name"], "Tin tức")
            self.assertIn(
                "source=vnexpress/category=giao-duc-tin-tuc/date=2026-12-17",
                entries["1001"]["path"],
            )
            self.assertEqual(entries["1002"]["category"], "")
            self.assertIn(
                "source=vnexpress/date=2026-12-16", entries["1002"]["path"]
            )

            # Prune vẫn xoá đúng thư mục local phẳng theo staged.name.
            result = prune_uploaded_articles(
                staging, output, state_db=base / "state.db"
            )
            self.assertEqual(result["staged_removed"], 2)
            self.assertEqual(result["output_removed"], 2)
            self.assertFalse((output / "1001_bai-moi").exists())
            self.assertFalse((output / "1002_bai-cu").exists())


if __name__ == "__main__":
    unittest.main()
