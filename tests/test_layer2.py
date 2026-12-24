"""Unit test Layer 2: chuẩn hóa NFC, tách 4 bảng Silver, Qdrant payload, TF-IDF.

Các test thuần Python chạy được trên host. Nhóm test Spark MLlib/Delta tự động
skip nếu host không cài pyspark và chạy đầy đủ trong container lakehouse_spark.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import json
import os
import sys
import tempfile
import types
import unicodedata
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
SPARK_DIR = ROOT / "02_spark_lakehouse"
if str(SPARK_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_DIR))

import backfill_bronze_to_silver as backfill_job  # noqa: E402
import lancedb_sync  # noqa: E402
import qdrant_sync  # noqa: E402
import transforms  # noqa: E402

FIXTURE_PATH = ROOT / "tests" / "fixtures" / "single_5155533_payload.json"
HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None
HAS_UNDERTHSEA = importlib.util.find_spec("underthesea") is not None


def load_fixture() -> dict:
    return json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))


class NormalizationTest(unittest.TestCase):
    def test_nfc_normalization_and_timestamp_vn(self) -> None:
        decomposed = unicodedata.normalize("NFD", "Giáo dục công nghệ")
        self.assertNotEqual(decomposed, unicodedata.normalize("NFC", decomposed))
        normalized = transforms.normalize_nfc(decomposed)
        self.assertTrue(unicodedata.is_normalized("NFC", normalized))
        self.assertEqual(normalized, "Giáo dục công nghệ")

        self.assertEqual(
            transforms.normalize_timestamp_vn("2026-12-14T00:15:09+00:00"),
            "2026-12-14T07:15:09+07:00",
        )
        self.assertEqual(
            transforms.normalize_timestamp_vn("2026-12-20T18:53:35+07:00"),
            "2026-12-20T18:53:35+07:00",
        )
        self.assertEqual(
            transforms.extract_published_date("2026-12-14T00:15:09+00:00"),
            "2026-12-14",
        )
        self.assertEqual(transforms.extract_published_date(""), "undated")
        # Ba kiểu ngày thực tế gặp ở các báo
        for raw, expected in (
            ("2026-12-22T06:05:00+07:00", "2026-12-22T06:05:00+07:00"),
            ("Tue, 22 Dec 2026 09:41:09 +0700", "2026-12-22T09:41:09+07:00"),
            ("2026-12-22 06:05 + 07:00", "2026-12-22T06:05:00+07:00"),
            # Đổi múi giờ làm sang ngày hôm sau ở Việt Nam
            ("Mon, 21 Dec 2026 20:16:21 +0000", "2026-12-22T03:16:21+07:00"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(transforms.normalize_timestamp_vn(raw), expected)
                self.assertEqual(transforms.extract_published_date(raw), expected[:10])
        for raw in ("không rõ", "Tue, 99 Dec 2026 09:41:09 +0700", "2026-12-22 - 5"):
            with self.subTest(raw=raw):
                self.assertEqual(transforms.extract_published_date(raw), "undated")
        self.assertEqual(
            transforms.normalize_timestamp_vn("2026-12-14T07:00:00+07:00"),
            "2026-12-14T07:00:00+07:00",
        )

    def test_extract_silver_tables_from_real_payload(self) -> None:
        payload = load_fixture()
        tables = transforms.extract_silver_tables_from_payload(payload)

        self.assertEqual(
            set(tables),
            {"articles", "article_images", "article_tags", "article_comments"},
        )
        self.assertEqual(len(tables["articles"]), 1)
        article = tables["articles"][0]
        self.assertEqual(article["global_article_id"], "vnexpress_5155533")
        self.assertEqual(article["source"], "vnexpress")
        self.assertEqual(article["category_slug"], "giao-duc")
        self.assertEqual(article["category_name"], "Giáo dục")
        self.assertEqual(article["published_date"], "2026-12-14")
        self.assertEqual(article["published_at_iso"], "2026-12-14T06:39:50+07:00")
        self.assertEqual(article["crawled_at"], "2026-12-20T18:53:35+07:00")
        self.assertEqual(article["word_count"], 1317)
        self.assertEqual(article["image_count"], 1)
        self.assertEqual(article["comment_total"], 56)
        self.assertEqual(article["reply_total"], 42)
        self.assertTrue(article["thumbnail_url"].startswith("https://"))
        self.assertEqual(article["canonical_url"], payload["canonical_url"])
        self.assertTrue(article["title"])
        self.assertEqual(
            set(article), set(transforms.ARTICLES_COLUMNS)
        )
        self.assertNotIn("raw_html", article)
        self.assertNotIn("blocks", article)
        self.assertTrue(unicodedata.is_normalized("NFC", article["title"]))

        # Ảnh gallery: map src/caption/credit, image_index bắt đầu từ 0
        images = tables["article_images"]
        self.assertEqual(len(images), 1)
        self.assertEqual(set(images[0]), set(transforms.ARTICLE_IMAGES_COLUMNS))
        self.assertEqual(images[0]["image_index"], 0)
        self.assertTrue(images[0]["src"].startswith("https://"))
        self.assertEqual(images[0]["credit"], "Hoàng Nam")

        # Tags NFC, không trùng
        tags = [row["tag"] for row in tables["article_tags"]]
        self.assertEqual(len(tags), len(set(tags)))
        self.assertIn("giáo viên", tags)
        self.assertIn("kpi", tags)
        self.assertTrue(all(unicodedata.is_normalized("NFC", tag) for tag in tags))

        # Comments thực tế: map id -> comment_id + giữ author/parent_id/reply_count
        comments = tables["article_comments"]
        self.assertEqual(len(comments), 56)
        first = comments[0]
        self.assertEqual(set(first), set(transforms.ARTICLE_COMMENTS_COLUMNS))
        self.assertEqual(first["comment_id"], "65261758")
        self.assertNotIn("id", first)
        self.assertEqual(first["author"], "Mẹ Nấm")
        self.assertIsInstance(first["likes"], int)
        self.assertEqual(first["likes"], 111)
        self.assertEqual(first["parent_id"], "65261758")
        self.assertEqual(first["reply_count"], 6)
        self.assertEqual(first["created_at"], "2026-12-14T07:15:09+07:00")
        ids = [row["comment_id"] for row in comments]
        self.assertEqual(len(ids), len(set(ids)))

    def test_silver_nfc_applied_on_decomposed_fields(self) -> None:
        payload = load_fixture()
        payload["article"]["title"] = unicodedata.normalize(
            "NFD", payload["article"]["title"]
        )
        payload["comments_normalized"][0]["content"] = unicodedata.normalize(
            "NFD", payload["comments_normalized"][0]["content"]
        )
        tables = transforms.extract_silver_tables_from_payload(payload)
        self.assertTrue(
            unicodedata.is_normalized("NFC", tables["articles"][0]["title"])
        )
        self.assertTrue(
            unicodedata.is_normalized(
                "NFC", tables["article_comments"][0]["content"]
            )
        )


class QdrantPayloadTest(unittest.TestCase):
    def test_payload_is_compact_contract_and_no_text(self) -> None:
        tables = transforms.extract_silver_tables_from_payload(load_fixture())
        article = tables["articles"][0]
        payload = qdrant_sync.build_qdrant_payload(
            {**article, "raw_html": "<html>secret</html>", "blocks": [{"text": "x"}]}
        )
        self.assertEqual(set(payload), set(qdrant_sync.PAYLOAD_FIELDS))
        self.assertEqual(
            set(payload),
            {
                "global_article_id",
                "title",
                "sapo",
                "source",
                "category_name",
                "published_date",
                "canonical_url",
                "thumbnail_url",
                "comment_total",
            },
        )
        for forbidden in ("raw_html", "text", "blocks", "html"):
            self.assertNotIn(forbidden, payload)
        self.assertEqual(payload["global_article_id"], "vnexpress_5155533")
        self.assertEqual(payload["comment_total"], 56)
        self.assertIsInstance(payload["comment_total"], int)
        self.assertLess(
            len(json.dumps(payload, ensure_ascii=False).encode("utf-8")), 3000
        )

    def test_deterministic_uuid5_and_embedding_text(self) -> None:
        first = qdrant_sync.point_id_for("vnexpress_5155533")
        second = qdrant_sync.point_id_for("vnexpress_5155533")
        other = qdrant_sync.point_id_for("tuoitre_5155533")
        self.assertEqual(first, second)
        self.assertNotEqual(first, other)
        import uuid

        self.assertEqual(uuid.UUID(first).version, 5)
        self.assertEqual(
            qdrant_sync.embedding_text_for("Tiêu đề", "Sapo"),
            "passage: Tiêu đề. Sapo",
        )


class _FakeEnumValue:
    def __init__(self, value: str) -> None:
        self.value = value

    def __str__(self) -> str:
        return self.value


class _FakeModel:
    def __init__(self, **kwargs) -> None:
        for key, value in kwargs.items():
            setattr(self, key, value)


@contextlib.contextmanager
def _qdrant_models_available():
    """Dùng qdrant_client thật nếu có; nếu không tạo stub models cho unit test host."""
    try:
        import qdrant_client.models  # noqa: F401
    except ImportError:
        models = types.ModuleType("qdrant_client.models")

        class Distance:
            COSINE = _FakeEnumValue("Cosine")

        class ScalarType:
            INT8 = _FakeEnumValue("int8")

        class PayloadSchemaType:
            KEYWORD = _FakeEnumValue("keyword")

        class VectorParams(_FakeModel):
            pass

        class VectorParamsDiff(_FakeModel):
            pass

        class ScalarQuantization(_FakeModel):
            pass

        class ScalarQuantizationConfig(_FakeModel):
            pass

        class HnswConfigDiff(_FakeModel):
            pass

        models.Distance = Distance
        models.ScalarType = ScalarType
        models.PayloadSchemaType = PayloadSchemaType
        models.VectorParams = VectorParams
        models.VectorParamsDiff = VectorParamsDiff
        models.ScalarQuantization = ScalarQuantization
        models.ScalarQuantizationConfig = ScalarQuantizationConfig
        models.HnswConfigDiff = HnswConfigDiff
        package = types.ModuleType("qdrant_client")
        package.models = models
        with mock.patch.dict(
            sys.modules,
            {"qdrant_client": package, "qdrant_client.models": models},
        ):
            yield
    else:
        yield


def _enum_value(value):
    return getattr(value, "value", value)


class QdrantOptimizationTest(unittest.TestCase):
    def test_create_new_collection_uses_optimized_config_and_payload_indexes(self) -> None:
        client = mock.MagicMock()
        client.collection_exists.return_value = False
        client.get_collection.return_value.payload_schema = {}

        with _qdrant_models_available():
            created = qdrant_sync.ensure_collection_optimized(
                client, "vn-news-lakehouse"
            )

        self.assertTrue(created)
        client.update_collection.assert_not_called()
        self.assertEqual(client.create_collection.call_count, 1)
        kwargs = client.create_collection.call_args.kwargs
        self.assertEqual(kwargs["collection_name"], "vn-news-lakehouse")

        vectors = kwargs["vectors_config"]
        self.assertEqual(vectors.size, 384)
        self.assertEqual(_enum_value(vectors.distance), "Cosine")
        self.assertIs(vectors.on_disk, True)

        quantization = kwargs["quantization_config"]
        self.assertEqual(_enum_value(quantization.scalar.type), "int8")
        self.assertEqual(quantization.scalar.quantile, 0.99)
        self.assertIs(quantization.scalar.always_ram, True)

        hnsw = kwargs["hnsw_config"]
        self.assertIs(hnsw.on_disk, False)

        index_calls = client.create_payload_index.call_args_list
        self.assertEqual(len(index_calls), 3)
        indexed_fields = set()
        for call in index_calls:
            index_kwargs = call.kwargs
            indexed_fields.add(index_kwargs["field_name"])
            self.assertEqual(index_kwargs["collection_name"], "vn-news-lakehouse")
            self.assertEqual(_enum_value(index_kwargs["field_schema"]), "keyword")
        self.assertEqual(
            indexed_fields, {"source", "category_name", "published_date"}
        )

    def test_existing_collection_updated_without_destructive_calls(self) -> None:
        client = mock.MagicMock()
        client.collection_exists.return_value = True
        # source đã có index -> phải bỏ qua, chỉ tạo 2 index còn lại
        client.get_collection.return_value.payload_schema = {"source": object()}

        with _qdrant_models_available():
            created = qdrant_sync.ensure_collection_optimized(
                client, "vn-news-lakehouse"
            )

        self.assertFalse(created)
        client.create_collection.assert_not_called()
        self.assertFalse(hasattr(client, "delete_collection") and client.delete_collection.called)
        self.assertEqual(client.update_collection.call_count, 1)
        kwargs = client.update_collection.call_args.kwargs
        self.assertEqual(kwargs["collection_name"], "vn-news-lakehouse")

        vectors_config = kwargs["vectors_config"]
        self.assertIsInstance(vectors_config, dict)
        self.assertIn("", vectors_config)
        self.assertIs(vectors_config[""].on_disk, True)

        quantization = kwargs["quantization_config"]
        self.assertEqual(_enum_value(quantization.scalar.type), "int8")
        self.assertEqual(quantization.scalar.quantile, 0.99)
        self.assertIs(quantization.scalar.always_ram, True)

        hnsw = kwargs["hnsw_config"]
        self.assertIs(hnsw.on_disk, False)

        indexed_fields = {
            call.kwargs["field_name"]
            for call in client.create_payload_index.call_args_list
        }
        self.assertEqual(indexed_fields, {"category_name", "published_date"})

    def test_existing_payload_index_error_is_ignored_safely(self) -> None:
        client = mock.MagicMock()
        client.collection_exists.return_value = False
        client.get_collection.return_value.payload_schema = {}
        client.create_payload_index.side_effect = Exception(
            "Payload index already exists"
        )
        with _qdrant_models_available():
            created = qdrant_sync.ensure_collection_optimized(
                client, "vn-news-lakehouse"
            )
        self.assertTrue(created)
        self.assertEqual(client.create_payload_index.call_count, 3)

    def test_cli_parser_supports_optimize_collection(self) -> None:
        args = qdrant_sync.build_parser().parse_args(["--optimize-collection"])
        self.assertTrue(args.optimize_collection)
        self.assertIsNone(args.collection)


class _LanceFakeEmbedder:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def encode(self, texts, **kwargs):
        items = list(texts)
        self.calls.append(items)
        vectors = []
        for text in items:
            lowered = str(text).lower()
            if any(token in lowered for token in ("kpi", "giáo viên", "giáo dục")):
                vec = [0.0] * 384
                vec[0] = 1.0
            elif any(token in lowered for token in ("xe", "ô tô", "điện")):
                vec = [0.0] * 384
                vec[1] = 1.0
            else:
                digest = hashlib.sha256(str(text).encode("utf-8")).digest()
                vec = [((digest[i % 32] - 128) / 128.0) for i in range(384)]
            vectors.append(vec)
        return vectors


class LanceDBChunkTest(unittest.TestCase):
    def test_chunk_vietnamese_nfc_overlap_and_no_content_loss(self) -> None:
        title = unicodedata.normalize("NFD", "Thầy cô bối rối chạy theo KPI")
        sapo = "Giáo viên TP HCM lo lắng vì KPI."
        paragraph = "Giáo dục Việt Nam cần đổi mới toàn diện và minh bạch. " * 30
        text = "Đoạn mở đầu về giáo viên.\n\n" + paragraph
        chunks = lancedb_sync.chunk_article_text(
            title,
            sapo,
            text,
            chunk_size=240,
            chunk_overlap=50,
            global_article_id="vnexpress_5155533",
            category_name="Giáo dục",
        )
        self.assertGreater(len(chunks), 2)
        self.assertEqual(chunks[0]["chunk_id"], "vnexpress_5155533_c000")
        self.assertEqual(chunks[0]["chunk_index"], 0)
        self.assertEqual(chunks[-1]["chunk_id"], f"vnexpress_5155533_c{len(chunks)-1:03d}")
        for idx, chunk in enumerate(chunks):
            self.assertEqual(chunk["chunk_id"], f"vnexpress_5155533_c{idx:03d}")
            self.assertEqual(chunk["chunk_index"], idx)
            self.assertLessEqual(len(chunk["chunk_text"]), 240)
            self.assertTrue(unicodedata.is_normalized("NFC", chunk["chunk_text"]))
            self.assertTrue(unicodedata.is_normalized("NFC", chunk["embedding_text"]))
            self.assertTrue(
                chunk["embedding_text"].startswith(
                    "passage: [Giáo dục] Thầy cô bối rối chạy theo KPI. "
                )
            )
        # Không mất nội dung: mọi từ của văn bản nguồn đều xuất hiện trong các chunk
        source_words = set(text.split())
        chunk_words = set(" ".join(chunk["chunk_text"] for chunk in chunks).split())
        self.assertTrue(source_words.issubset(chunk_words))
        # Có overlap giữa chunk trước và chunk sau
        overlap_found = False
        for prev, nxt in zip(chunks, chunks[1:]):
            prev_words = set(prev["chunk_text"].split())
            next_words = set(nxt["chunk_text"].split())
            if prev_words & next_words:
                overlap_found = True
                break
        self.assertTrue(overlap_found)

    def test_chunk_fallbacks_text_empty_sapo_title(self) -> None:
        chunks = lancedb_sync.chunk_article_text(
            "Tiêu đề gốc",
            "Sapo dự phòng",
            "   ",
            global_article_id="vnexpress_1",
            category_name="Thời sự",
        )
        self.assertEqual(len(chunks), 1)
        self.assertEqual(chunks[0]["chunk_text"], "Sapo dự phòng")
        self.assertIn("passage: [Thời sự] Tiêu đề gốc. Sapo dự phòng", chunks[0]["embedding_text"])

        chunks_title = lancedb_sync.chunk_article_text(
            "Chỉ có tiêu đề", "", "", global_article_id="vnexpress_2"
        )
        self.assertEqual(len(chunks_title), 1)
        self.assertEqual(chunks_title[0]["chunk_text"], "Chỉ có tiêu đề")

        chunks_empty = lancedb_sync.chunk_article_text("", "", "", global_article_id="vnexpress_3")
        self.assertEqual(len(chunks_empty), 1)
        self.assertEqual(chunks_empty[0]["chunk_id"], "vnexpress_3_c000")


class LanceDBLocalTableTest(unittest.TestCase):
    ARTICLES = [
        {
            "global_article_id": "vnexpress_5155533",
            "title": "Thầy cô bối rối chạy theo minh chứng KPI",
            "sapo": "Giáo viên TP HCM lo lắng vì KPI.",
            "text": "Giáo viên TP HCM bối rối vì KPI đánh giá mới. Học sinh cũng quan tâm.",
            "source": "vnexpress",
            "category_name": "Giáo dục",
            "published_date": "2026-12-14",
            "canonical_url": "https://vnexpress.net/a-5155533.html",
            "thumbnail_url": "https://cdn.example/thumb.jpg",
            "comment_total": 56,
        },
        {
            "global_article_id": "tuoitre_100",
            "title": "Thị trường xe điện bùng nổ",
            "sapo": "Xe điện tăng trưởng mạnh.",
            "text": "Thị trường xe ô tô điện tại Việt Nam tăng trưởng mạnh mẽ trong năm 2026.",
            "source": "tuoitre",
            "category_name": "Thị trường xe",
            "published_date": "2026-12-15",
            "canonical_url": "https://tuoitre.vn/b.htm",
            "thumbnail_url": "",
            "comment_total": 10,
        },
    ]

    def test_upsert_merge_insert_idempotent_and_stats(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            embedder = _LanceFakeEmbedder()
            n1 = lancedb_sync.upsert_articles_to_lancedb(
                self.ARTICLES,
                "vn_news_chunks",
                local_path=tmp,
                embedder=embedder,
                embed_batch_size=2,
                upsert_batch_size=2,
            )
            n2 = lancedb_sync.upsert_articles_to_lancedb(
                self.ARTICLES,
                "vn_news_chunks",
                local_path=tmp,
                embedder=embedder,
                embed_batch_size=2,
                upsert_batch_size=2,
            )
            self.assertGreaterEqual(n1, 2)
            self.assertEqual(n1, n2)
            self.assertTrue(all(len(call) > 0 for call in embedder.calls))
            self.assertTrue(
                any("passage: [Giáo dục] Thầy cô bối rối" in text for call in embedder.calls for text in call)
            )

            stats = lancedb_sync.lancedb_stats(
                table_name="vn_news_chunks", local_path=tmp
            )
            self.assertTrue(stats["exists"])
            self.assertEqual(stats["total_chunks"], n1)
            self.assertEqual(stats["unique_articles"], 2)
            self.assertFalse(stats["fts_index"])
            self.assertFalse(stats["vector_index"])
            self.assertEqual(
                stats["schema_columns"], list(lancedb_sync.CHUNK_COLUMNS)
            )

            db = lancedb_sync.connect_lancedb(local_path=tmp)
            table = db.open_table("vn_news_chunks")
            columns = list(table.schema.names)
            self.assertEqual(columns, list(lancedb_sync.CHUNK_COLUMNS))
            arrow = table.to_arrow()
            row = arrow.slice(0, 1).to_pylist()[0]
            self.assertEqual(len(row["vector"]), 384)
            self.assertEqual(row["chunk_id"], f"{row['global_article_id']}_c000")

            index_result = lancedb_sync.ensure_lancedb_indexes(table)
            self.assertTrue(index_result["fts_index"])
            self.assertFalse(index_result["vector_index"])
            stats_after = lancedb_sync.lancedb_stats(
                table_name="vn_news_chunks", local_path=tmp
            )
            self.assertTrue(stats_after["fts_index"])
            self.assertFalse(stats_after["vector_index"])

    def test_vector_index_threshold_calls_create_index_only_when_large(self) -> None:
        small_table = mock.MagicMock()
        small_table.count_rows.return_value = 97
        res_small = lancedb_sync.ensure_lancedb_indexes(small_table)
        self.assertTrue(res_small["fts_index"])
        self.assertFalse(res_small["vector_index"])
        small_table.create_index.assert_not_called()

        large_table = mock.MagicMock()
        large_table.count_rows.return_value = 20_000
        res_large = lancedb_sync.ensure_lancedb_indexes(large_table)
        self.assertTrue(res_large["fts_index"])
        self.assertTrue(res_large["vector_index"])
        large_table.create_index.assert_called_once()
        kwargs = large_table.create_index.call_args.kwargs
        self.assertEqual(kwargs["metric"], "cosine")
        self.assertEqual(kwargs["index_type"], "IVF_PQ")
        self.assertEqual(kwargs["vector_column_name"], "vector")
        self.assertEqual(kwargs["num_sub_vectors"], 48)

    def test_connect_lancedb_azure_storage_options_without_secret_hardcode(self) -> None:
        fake_lancedb = mock.MagicMock()
        with mock.patch.dict(
            os.environ,
            {
                "AZURE_STORAGE_ACCOUNT": "ntquang0410",
                "AZURE_STORAGE_CONTAINER": "lakehouse",
                "AZURE_STORAGE_KEY": "dummy-key-for-test",
                "LANCEDB_URI": "",
            },
            clear=False,
        ), mock.patch.dict(sys.modules, {"lancedb": fake_lancedb}):
            lancedb_sync.connect_lancedb()
        fake_lancedb.connect.assert_called_once_with(
            "az://lakehouse/lancedb",
            storage_options={
                "account_name": "ntquang0410",
                "account_key": "dummy-key-for-test",
            },
        )
        cfg = lancedb_sync.get_lancedb_config()
        self.assertEqual(cfg["uri"], "az://lakehouse/lancedb")
        self.assertEqual(cfg["table"], "vn_news_chunks")

    def test_cli_parser_flags(self) -> None:
        parser = lancedb_sync.build_parser()
        args = parser.parse_args(["--stats", "--build-indexes", "--vector-index-min-rows", "5"])
        self.assertTrue(args.stats)
        self.assertTrue(args.build_indexes)
        self.assertEqual(args.vector_index_min_rows, 5)


class BackfillGoldOnlyTest(unittest.TestCase):
    def test_parser_and_source_skip_gold_no_vector_backends(self) -> None:
        parser = backfill_job.build_parser()
        args = parser.parse_args(["--source", "vnexpress", "--skip-gold"])
        self.assertEqual(args.source, "vnexpress")
        self.assertTrue(args.skip_gold)
        self.assertFalse(args.gold_only)
        with mock.patch.dict(os.environ, {"VECTOR_BACKEND": "lancedb"}, clear=False):
            self.assertEqual(backfill_job.resolve_vector_backends(args), [])
        gold_args = parser.parse_args(["--gold-only"])
        self.assertTrue(gold_args.gold_only)

    def test_gold_only_calls_rebuild_without_bronze_read_or_embedding_model(self) -> None:
        fake_spark = mock.MagicMock()
        gold_counts = {
            "daily_metrics": 1,
            "top_engagement": 1,
            "tfidf_keywords": 1,
        }
        with tempfile.TemporaryDirectory() as tmp:
            with (
                mock.patch.object(
                    backfill_job.spark_session,
                    "build_spark_session",
                    return_value=fake_spark,
                ) as build_spark,
                mock.patch.object(
                    backfill_job.transforms,
                    "rebuild_gold_tables",
                    return_value=gold_counts,
                ) as rebuild_gold,
                mock.patch.object(
                    backfill_job.lancedb_sync, "upsert_articles_to_lancedb"
                ) as upsert_lance,
                mock.patch.object(
                    backfill_job.lancedb_sync, "get_embedding_model"
                ) as lance_model,
                mock.patch.object(
                    backfill_job.qdrant_sync, "sync_articles_df"
                ) as sync_qdrant,
                mock.patch.object(
                    backfill_job.qdrant_sync, "get_embedding_model"
                ) as qdrant_model,
            ):
                rc = backfill_job.main(["--local-path", tmp, "--gold-only"])
        self.assertEqual(rc, 0)
        build_spark.assert_called_once()
        self.assertTrue(build_spark.call_args.kwargs.get("local_mode"))
        rebuild_gold.assert_called_once_with(fake_spark, str(Path(tmp).resolve()))
        upsert_lance.assert_not_called()
        lance_model.assert_not_called()
        sync_qdrant.assert_not_called()
        qdrant_model.assert_not_called()
        self.assertFalse(fake_spark.read.called)
        fake_spark.stop.assert_called_once()


@unittest.skipUnless(HAS_UNDERTHSEA, "underthesea chưa cài trên host")
class TokenizerTest(unittest.TestCase):
    def test_tokenize_vietnamese_uses_underthesea_and_keeps_compound_words(self) -> None:
        tokens = transforms.tokenize_vietnamese(
            "Giáo dục công nghệ thông tin phát triển mạnh mẽ."
        )
        self.assertTrue(tokens)
        self.assertTrue(all(t == t.lower() for t in tokens))
        self.assertTrue(any("_" in t for t in tokens))
        self.assertNotIn("và", tokens)

    def test_tokenize_drops_number_phrases_and_units_but_keeps_names(self) -> None:
        raw = ["1.700 điểm", "2-0 Fulham", "| A00", "tỷ", "USD", "c", "U23", "Covid-19", "giá xăng"]
        with mock.patch("underthesea.word_tokenize", return_value=raw):
            tokens = transforms.tokenize_vietnamese("nội dung bất kỳ")
        self.assertEqual(tokens, ["a00", "u23", "covid-19", "giá_xăng"])

    def test_tfidf_source_uses_count_vectorizer_and_idf(self) -> None:
        source = (SPARK_DIR / "transforms.py").read_text(encoding="utf-8")
        self.assertIn("from pyspark.ml.feature import CountVectorizer, IDF", source)
        self.assertIn("CountVectorizer(", source)
        self.assertNotIn("HashingTF(", source)


@unittest.skipUnless(HAS_PYSPARK, "pyspark chưa cài trên host; chạy trong container lakehouse_spark")
class SparkLayer2Test(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        import spark_session

        cls._tmp = tempfile.TemporaryDirectory(prefix="layer2_spark_")
        cls.base_path = str(Path(cls._tmp.name) / "lakehouse")
        cls.spark = spark_session.build_spark_session(
            "test-layer2",
            local_mode=True,
            extra_conf={
                "spark.jars.packages": spark_session.DELTA_PACKAGE,
                "spark.sql.warehouse.dir": str(Path(cls._tmp.name) / "warehouse"),
            },
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        cls._tmp.cleanup()

    def test_rss_message_without_comments_keeps_existing_comments(self) -> None:
        """Tin RSS (không kèm bình luận) không được xóa bình luận đã có trong Silver."""
        base = f"{self.base_path}_rss"
        full = load_fixture()

        def upsert(payload) -> None:
            df = self.spark.createDataFrame(
                [(json.dumps(payload, ensure_ascii=False),)], ["payload_json"]
            )
            transforms.upsert_silver_tables(
                self.spark,
                transforms.extract_silver_tables(self.spark, df, payload_col="payload_json"),
                base,
            )

        def article():
            rows = self.spark.read.format("delta").load(f"{base}/silver/articles").collect()
            self.assertEqual(len(rows), 1)
            return rows[0]

        def comment_count() -> int:
            return self.spark.read.format("delta").load(f"{base}/silver/article_comments").count()

        upsert(full)
        before = article()
        self.assertGreater(before["comment_total"], 0)
        self.assertEqual(comment_count(), 56)

        rss = json.loads(json.dumps(full))
        rss["article"]["title"] = "Tiêu đề đã sửa"
        rss["comments_normalized"] = []
        rss["comments_summary"] = {
            **rss["comments_summary"], "total": None, "reply_total": None, "fetched": 0,
        }
        upsert(rss)
        after = article()
        self.assertEqual(after["title"], "Tiêu đề đã sửa")
        self.assertEqual(after["comment_total"], before["comment_total"])
        self.assertEqual(after["reply_total"], before["reply_total"])
        self.assertEqual(comment_count(), 56)

        # Tin có bình luận vẫn thay bộ bình luận cũ của bài như trước
        newer = json.loads(json.dumps(full))
        newer["comments_normalized"] = newer["comments_normalized"][:3]
        newer["comments_summary"] = {**newer["comments_summary"], "total": 3}
        upsert(newer)
        self.assertEqual(comment_count(), 3)
        self.assertEqual(article()["comment_total"], 3)

        # Bài chưa có trong Silver được chèn thêm, bài cũ giữ nguyên
        other = json.loads(json.dumps(full))
        other["global_article_id"] = "vnexpress_9999009"
        other["source_article_id"] = "9999009"
        upsert(other)
        rows = self.spark.read.format("delta").load(f"{base}/silver/articles").collect()
        self.assertEqual(
            {row["global_article_id"]: row["comment_total"] for row in rows},
            {full["global_article_id"]: 3, "vnexpress_9999009": before["comment_total"]},
        )
        self.assertEqual(comment_count(), 3 + 56)

    def test_spark_extract_upsert_and_gold_pipeline(self) -> None:
        from pyspark.sql import functions as F

        fixture = load_fixture()
        second = json.loads(json.dumps(fixture))
        second["global_article_id"] = "vnexpress_9999001"
        second["source_article_id"] = "9999001"
        second["url"] = "https://vnexpress.net/bai-test-9999001.html"
        second["canonical_url"] = second["url"]
        second["article"]["title"] = "Công nghệ giáo dục trực tuyến"
        second["article"]["sapo"] = "Học sinh học công nghệ mới"
        second["article"]["text"] = "Công nghệ giáo dục trực tuyến giúp học sinh học tốt hơn."
        second["article"]["images"] = []
        second["article"]["primary_image_urls"] = []
        second["article"]["published_at_iso"] = "2026-12-15T08:00:00+07:00"
        second["comments_normalized"] = []
        second["comments_summary"] = {
            **second["comments_summary"],
            "total": 0,
            "reply_total": 0,
            "fetched": 0,
        }
        third = json.loads(json.dumps(second))
        third["global_article_id"] = "vnexpress_9999002"
        third["source_article_id"] = "9999002"
        third["url"] = "https://vnexpress.net/bai-test-9999002.html"
        third["canonical_url"] = third["url"]
        third["article"]["title"] = "Giáo dục đổi mới"
        third["article"]["sapo"] = "Trường học đổi mới giáo dục"
        third["article"]["text"] = "Giáo dục đổi mới giúp học sinh phát triển."

        bronze = self.spark.createDataFrame(
            [
                (json.dumps(fixture, ensure_ascii=False),),
                (json.dumps(second, ensure_ascii=False),),
                (json.dumps(third, ensure_ascii=False),),
            ],
            ["payload_json"],
        )
        tables = transforms.extract_silver_tables(
            self.spark, bronze, payload_col="payload_json"
        )
        self.assertEqual(tables["articles"].count(), 3)
        self.assertEqual(tables["article_images"].count(), 1)
        self.assertEqual(tables["article_comments"].count(), 56)
        self.assertIn("thumbnail_url", tables["articles"].columns)
        self.assertNotIn("raw_html", tables["articles"].columns)

        first_comment = (
            tables["article_comments"]
            .filter(F.col("comment_id") == "65261758")
            .collect()[0]
        )
        self.assertEqual(first_comment["author"], "Mẹ Nấm")
        self.assertEqual(first_comment["created_at"], "2026-12-14T07:15:09+07:00")

        # Ghi Silver lần 1 rồi ghi lại lần 2 để kiểm tra idempotent
        transforms.upsert_silver_tables(self.spark, tables, self.base_path)
        transforms.upsert_silver_tables(self.spark, tables, self.base_path)

        articles = self.spark.read.format("delta").load(
            f"{self.base_path}/silver/articles"
        )
        comments = self.spark.read.format("delta").load(
            f"{self.base_path}/silver/article_comments"
        )
        images = self.spark.read.format("delta").load(
            f"{self.base_path}/silver/article_images"
        )
        tags = self.spark.read.format("delta").load(
            f"{self.base_path}/silver/article_tags"
        )
        self.assertEqual(articles.count(), 3)
        self.assertEqual(comments.count(), 56)
        self.assertEqual(images.count(), 1)
        # 3 bài, mỗi bài 5 tag từ fixture = 15 (không bị nhân đôi sau 2 lần upsert)
        self.assertEqual(tags.count(), 15)
        self.assertNotIn("raw_html", articles.columns)
        self.assertIn("published_date", articles.columns)
        self.assertEqual(
            articles.filter(F.col("global_article_id") == "vnexpress_5155533")
            .select("published_date")
            .collect()[0][0],
            "2026-12-14",
        )

        # Gold: daily_metrics, top_engagement (thumbnail_url), tfidf_keywords
        gold_counts = transforms.rebuild_gold_tables(self.spark, self.base_path)
        self.assertGreaterEqual(gold_counts["daily_metrics"], 2)
        self.assertGreaterEqual(gold_counts["top_engagement"], 1)
        self.assertGreater(gold_counts["tfidf_keywords"], 0)

        top = self.spark.read.format("delta").load(
            f"{self.base_path}/gold/top_engagement"
        )
        self.assertIn("thumbnail_url", top.columns)
        self.assertEqual(
            set(top.columns), set(transforms.TOP_ENGAGEMENT_COLUMNS)
        )
        top_row = top.filter(F.col("global_article_id") == "vnexpress_5155533").collect()[0]
        self.assertTrue(top_row["thumbnail_url"].startswith("https://"))
        self.assertGreater(top_row["comment_total"], 0)

        keywords = self.spark.read.format("delta").load(
            f"{self.base_path}/gold/tfidf_keywords"
        )
        self.assertEqual(
            set(keywords.columns), set(transforms.TFIDF_KEYWORDS_COLUMNS)
        )
        rows = keywords.collect()
        self.assertTrue(rows)
        for row in rows:
            self.assertGreater(row["tfidf_score"], 0)
            self.assertGreaterEqual(row["keyword_rank"], 1)
        # Từ khóa phải tra ngược đúng từ vốn từ của bài (không phải hash index)
        doc_tokens = set(
            transforms.tokenize_vietnamese(
                " ".join(
                    [
                        fixture["article"]["title"],
                        fixture["article"]["sapo"],
                        fixture["article"]["text"],
                    ]
                )
            )
        )
        vn_rows = [r for r in rows if r["global_article_id"] == "vnexpress_5155533"]
        for row in vn_rows:
            self.assertIn(row["keyword"], doc_tokens)

        # Kiểm tra TF-IDF trực tiếp: keyword nằm trong vocabulary bài, xếp hạng giảm dần
        by_article = {}
        for row in vn_rows:
            by_article.setdefault(row["global_article_id"], []).append(row)
        for items in by_article.values():
            ranks = [r["keyword_rank"] for r in items]
            self.assertEqual(ranks, sorted(ranks))
            scores = [r["tfidf_score"] for r in items]
            self.assertEqual(scores, sorted(scores, reverse=True))


if __name__ == "__main__":
    unittest.main()
