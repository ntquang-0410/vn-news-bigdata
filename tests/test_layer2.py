"""Unit test Layer 2: chuẩn hóa NFC, tách 4 bảng Silver, Qdrant payload, TF-IDF.

Các test thuần Python chạy được trên host. Nhóm test Spark MLlib/Delta tự động
skip nếu host không cài pyspark và chạy đầy đủ trong container lakehouse_spark.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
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
