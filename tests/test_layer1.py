"""Test Layer 1: compact JSON, global_article_id, Packer archive -> Parquet, local storage."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import pyarrow.parquet as pq

from unittest.mock import MagicMock, patch

from crawler.adls_storage import LocalLakeStorage
from crawler.compact import (
    build_compact_payload,
    compact_from_archive_dir,
    global_article_id,
    source_article_id_from_url,
)
from crawler.main import build_parser
from crawler.packer import PACKER_PARQUET_FIELDS, pack_archive
from crawler.storage import SeenStore
from tests.test_sites import TUOITRE_HTML


def write_archive_article(
    root: Path,
    article_id: str,
    *,
    source: str = "vnexpress",
    category: dict | None = None,
) -> Path:
    if source == "vnexpress":
        url = f"https://vnexpress.net/bai-viet-{article_id}.html"
    else:
        url = f"https://tuoitre.vn/bai-viet-{article_id}.htm"
    d = root / f"{article_id}_bai-viet-{article_id}"
    d.mkdir(parents=True)
    cat = category or {
        "source": source,
        "name": "Thời sự",
        "slug": "thoi-su",
        "url": "https://vnexpress.net/thoi-su",
    }
    manifest = {
        "url": url,
        "final_url": url,
        "article_id": article_id,
        "title": f"Tiêu đề {article_id}",
        "crawled_at": "2026-12-18T10:00:00+07:00",
        "category": cat,
        "article": {
            "published_at": {"iso": "2026-12-18T08:00:00+07:00"},
            "authors": ["Tác giả A"],
            "tags": ["tag1", "tag2"],
            "stats": {"chars": 100, "images": 1},
        },
        "comments": {
            "site": source,
            "available": True,
            "error": None,
            "total": 1,
            "totalitem": 1,
            "reply_total": 0,
            "reply_fetched": 0,
            "fetched": 1,
        },
    }
    bundle = {
        "crawl": {"crawled_at": "2026-12-18T10:00:00+07:00"},
        "category": cat,
        "source": {
            "site": "vnexpress.net",
            "site_name": source,
            "url": url,
            "canonical": url,
            "article_id": article_id,
        },
        "article": {
            "title": f"Tiêu đề {article_id}",
            "sapo": f"Sapo {article_id}",
            "text": f"Nội dung bài {article_id}",
            "markdown": f"# Tiêu đề {article_id}\n\nNội dung",
            "published_at": {"iso": "2026-12-18T08:00:00+07:00"},
            "authors": ["Tác giả A"],
            "tags": ["tag1", "tag2"],
            "images": [
                {
                    "src": f"https://cdn.example/{article_id}.jpg",
                    "caption": "Ảnh minh hoạ",
                    "credit": "Nguồn",
                    "alt": "alt",
                }
            ],
            "section": [{"text": "Thời sự", "href": "https://vnexpress.net/thoi-su"}],
        },
    }
    comments = {
        "site": source,
        "available": True,
        "error": None,
        "total": 1,
        "totalitem": 1,
        "reply_total": 0,
        "reply_fetched": 0,
        "fetched": 1,
        "normalized": [
            {
                "id": "c1",
                "parent_id": None,
                "author": "Bạn đọc",
                "content": "Bình luận hay",
                "created_at": "2026-12-18T09:00:00+07:00",
                "likes": 2,
                "reply_count": 0,
                "replies": [],
            }
        ],
    }
    (d / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False), encoding="utf-8")
    (d / "article.json").write_text(json.dumps(bundle, ensure_ascii=False), encoding="utf-8")
    (d / "comments.json").write_text(json.dumps(comments, ensure_ascii=False), encoding="utf-8")
    return d


class CompactPayloadTest(unittest.TestCase):
    def test_url_and_global_id(self) -> None:
        self.assertEqual(
            source_article_id_from_url(
                "vnexpress", "https://vnexpress.net/bai-viet-5155533.html"
            ),
            "5155533",
        )
        self.assertEqual(
            global_article_id("vnexpress", "5155533"), "vnexpress_5155533"
        )
        self.assertEqual(
            source_article_id_from_url(
                "tuoitre", "https://tuoitre.vn/bai-10026121413153975.htm"
            ),
            "10026121413153975",
        )

    def test_build_compact_payload_from_html(self) -> None:
        payload = build_compact_payload(
            TUOITRE_HTML,
            "https://tuoitre.vn/bai-10026121413153975.htm",
            source="tuoitre",
            mode="single",
            comments={
                "site": "tuoitre",
                "available": True,
                "total": 1,
                "fetched": 1,
                "normalized": [{"id": "1", "content": "hay"}],
            },
        )
        self.assertEqual(payload["global_article_id"], "tuoitre_10026121413153975")
        self.assertEqual(payload["source_article_id"], "10026121413153975")
        self.assertEqual(payload["schema_version"], 1)
        self.assertEqual(payload["ingest_mode"], "single")
        self.assertNotIn("raw_html", payload)
        self.assertEqual(payload["category"]["slug"], "cong-nghe")
        self.assertTrue(payload["article"]["images"])
        self.assertEqual(payload["article"]["images"][0]["credit"], "REUTERS")
        self.assertEqual(payload["comments_summary"]["total"], 1)
        self.assertEqual(len(payload["comments_normalized"]), 1)
        self.assertLess(len(json.dumps(payload, ensure_ascii=False).encode()), 20000)

    def test_compact_from_archive_dir(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_archive_article(root, "5155001")
            payload = compact_from_archive_dir(root / "5155001_bai-viet-5155001")
            assert payload is not None
            self.assertEqual(payload["global_article_id"], "vnexpress_5155001")
            self.assertEqual(payload["category"]["slug"], "thoi-su")
            self.assertEqual(payload["article"]["title"], "Tiêu đề 5155001")
            self.assertEqual(
                payload["article"]["images"][0]["src"],
                "https://cdn.example/5155001.jpg",
            )
            self.assertEqual(
                payload["comments_normalized"][0]["content"], "Bình luận hay"
            )
            self.assertEqual(payload["ingest_mode"], "backfill")
            self.assertNotIn("raw_html", payload)


class PackerStorageTest(unittest.TestCase):
    def test_pack_archive_per_source_limit_balances_sources_before_limit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            archive = base / "VN_News"
            cache = base / "cache"
            archive.mkdir()
            # Tên folder tuoitre đứng trước vnexpress theo thứ tự sorted()
            for aid in ("10000000000000001", "10000000000000002", "10000000000000003"):
                write_archive_article(archive, aid, source="tuoitre")
            for aid in ("5155001", "5155002", "5155003"):
                write_archive_article(archive, aid, source="vnexpress")
            batches = pack_archive(
                archive,
                cache,
                batch_size=10,
                limit=4,
                per_source_limit=2,
                run_ts="20261221_000000",
                key_prefix="bronze/backfill",
            )
            counts = {b["source"]: b["count"] for b in batches}
            self.assertEqual(counts, {"tuoitre": 2, "vnexpress": 2})
            self.assertEqual(sum(counts.values()), 4)
            for batch in batches:
                table = pq.read_table(batch["local_path"])
                gids = table.column("global_article_id").to_pylist()
                self.assertTrue(all(g.startswith(batch["source"] + "_") for g in gids))

    def test_pack_archive_skip_seen_and_streaming_batch_sink(self) -> None:
        from crawler.storage import SeenStore

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            archive = base / "VN_News"
            cache = base / "cache"
            archive.mkdir()
            for aid in ("5157001", "5157002", "5157003", "5157004"):
                write_archive_article(archive, aid, source="vnexpress")
            store = SeenStore(base / "seen_urls.db")
            try:
                store.mark_many(
                    [
                        {
                            "global_article_id": "vnexpress_5157001",
                            "url": "https://vnexpress.net/bai-viet-5157001.html",
                            "source": "vnexpress",
                            "ingest_mode": "backfill",
                            "title": "old",
                        },
                        {
                            "global_article_id": "vnexpress_5157002",
                            "url": "https://vnexpress.net/bai-viet-5157002.html",
                            "source": "vnexpress",
                            "ingest_mode": "backfill",
                            "title": "old2",
                        },
                    ]
                )
                self.assertIn("vnexpress_5157001", store.all_ids())
                uploaded: list[dict] = []
                batches = pack_archive(
                    archive,
                    cache,
                    batch_size=1,
                    run_ts="20261221_010000",
                    key_prefix="bronze/backfill",
                    seen_store=store,
                    skip_seen=True,
                    batch_sink=lambda batch: (
                        uploaded.append(batch),
                        store.mark_many(batch.get("seen_records") or []),
                        Path(batch["local_path"]).unlink(),
                    ),
                )
                gids = sorted(
                    rec["global_article_id"]
                    for b in uploaded
                    for rec in b.get("seen_records") or []
                )
                self.assertEqual(len(batches), 2)
                self.assertEqual(
                    gids,
                    ["vnexpress_5157003", "vnexpress_5157004"],
                )
                self.assertEqual(len(uploaded), 2)
                self.assertEqual(store.count(), 4)
                self.assertTrue(all(not Path(b["local_path"]).exists() for b in uploaded))
                # Chạy lại cùng seen store: không còn bài mới
                self.assertEqual(
                    pack_archive(
                        archive,
                        cache,
                        batch_size=1,
                        run_ts="20261221_010001",
                        key_prefix="bronze/backfill",
                        seen_store=store,
                        skip_seen=True,
                    ),
                    [],
                )
            finally:
                store.close()

    def test_discover_archive_article_dirs_flat_and_nested_fallback(self) -> None:
        from crawler.packer import discover_archive_article_dirs

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            flat = base / "flat"
            flat.mkdir()
            write_archive_article(flat, "5156001")
            (flat / "categories").mkdir()
            self.assertEqual(
                [p.name for p in discover_archive_article_dirs(flat)],
                ["5156001_bai-viet-5156001"],
            )
            self.assertEqual(
                len(discover_archive_article_dirs(flat, limit=1)), 1
            )

            nested = base / "nested"
            (nested / "tuoitre").mkdir(parents=True)
            write_archive_article(nested / "tuoitre", "10000000000000001", source="tuoitre")
            self.assertEqual(
                [p.name for p in discover_archive_article_dirs(nested)],
                ["10000000000000001_bai-viet-10000000000000001"],
            )

    def test_pack_archive_creates_one_parquet_per_1000_style_batch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            archive = base / "VN_News"
            cache = base / "cache"
            archive.mkdir()
            for aid in ("5155001", "5155002", "5155003"):
                write_archive_article(archive, aid)
            batches = pack_archive(
                archive,
                cache,
                batch_size=2,
                run_ts="20261219_000000",
                key_prefix="bronze/backfill",
            )
            self.assertEqual(len(batches), 2)
            self.assertEqual([b["count"] for b in batches], [2, 1])
            self.assertEqual(
                batches[0]["key"],
                "bronze/backfill/source=vnexpress/batch_20261219_000000_0001.parquet",
            )
            table = pq.read_table(batches[0]["local_path"])
            self.assertEqual(table.column_names, list(PACKER_PARQUET_FIELDS))
            payload = json.loads(table.column("payload_json")[0].as_py())
            self.assertTrue(payload["global_article_id"].startswith("vnexpress_"))
            self.assertTrue(payload["global_article_id"])
            self.assertNotIn("raw_html", payload)

            storage = LocalLakeStorage(base / "lake")
            for batch in batches:
                uri = storage.upload_file(batch["local_path"], batch["key"])
                self.assertTrue(Path(uri).exists())
            self.assertEqual(len(storage.list_keys("bronze/backfill")), 2)
            downloaded = storage.download_file(
                batches[0]["key"], base / "download.parquet"
            )
            self.assertEqual(downloaded.stat().st_size, Path(batches[0]["local_path"]).stat().st_size)

    def test_seen_store_accepts_compact_global_id(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = SeenStore(Path(tmp) / "seen.db")
            payload = {
                "global_article_id": "vnexpress_5155555",
                "url": "https://vnexpress.net/a-5155555.html",
                "source": "vnexpress",
                "ingest_mode": "replay",
                "title": "X",
            }
            store.mark(payload)
            self.assertEqual(store.seen_ids(["vnexpress_5155555"]), {"vnexpress_5155555"})
            self.assertEqual(store.count(source="vnexpress", mode="replay"), 1)
            store.close()

    def test_cli_has_four_modes_and_layer1_options(self) -> None:
        parser = build_parser()
        args = parser.parse_args(
            ["--mode", "single", "--url", "https://vnexpress.net/a-1.html"]
        )
        self.assertEqual(args.mode, "single")
        self.assertEqual(args.url, "https://vnexpress.net/a-1.html")
        args2 = parser.parse_args(
            [
                "--mode",
                "backfill",
                "--input",
                "/data/VN_News",
                "--batch-size",
                "1000",
                "--storage-backend",
                "local",
            ]
        )
        self.assertEqual(args2.mode, "backfill")
        self.assertEqual(args2.input, "/data/VN_News")
        self.assertEqual(args2.batch_size, 1000)
        args3 = parser.parse_args([
            "--mode", "backfill", "--limit", "10000", "--per-source-limit", "5000",
        ])
        self.assertEqual(args3.limit, 10000)
        self.assertEqual(args3.per_source_limit, 5000)
        self.assertFalse(args3.skip_seen)
        args4 = parser.parse_args([
            "--mode", "backfill", "--limit", "50000", "--skip-seen",
            "--state-db", "state/seen_urls.db",
        ])
        self.assertTrue(args4.skip_seen)
        self.assertEqual(args4.state_db, "state/seen_urls.db")
        self.assertEqual(args2.storage_backend, "local")
        self.assertIn("replay", parser._option_string_actions["--mode"].choices)


class KafkaAdminTest(unittest.TestCase):
    def test_wait_for_kafka_admin_uses_list_topics_without_timeout(self) -> None:
        from crawler.storage import _wait_for_kafka_admin

        admin = MagicMock()
        admin.list_topics.return_value = []
        with patch("crawler.storage.KafkaAdminClient", return_value=admin):
            _wait_for_kafka_admin("kafka:9092", "vn_news_raw", 3, wait_seconds=1)
        admin.list_topics.assert_called_once_with()
        admin.create_topics.assert_called_once()
        admin.close.assert_called_once()

    def test_wait_for_kafka_admin_skips_create_when_topic_exists(self) -> None:
        from crawler.storage import _wait_for_kafka_admin

        admin = MagicMock()
        admin.list_topics.return_value = ["vn_news_raw"]
        with patch("crawler.storage.KafkaAdminClient", return_value=admin):
            _wait_for_kafka_admin("kafka:9092", "vn_news_raw", 3, wait_seconds=1)
        admin.list_topics.assert_called_once_with()
        admin.create_topics.assert_not_called()
        admin.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
