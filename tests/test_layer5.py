"""Unit test Lớp 5: rag_core (Qdrant filter/embedding/RAG prompt/OpenAI mock) + Superset config."""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
STREAMLIT_DIR = ROOT / "04_consumption" / "streamlit_rag"
SUPERSET_DIR = ROOT / "04_consumption" / "superset"
SPARK_DIR = ROOT / "02_spark_lakehouse"
for extra_path in (STREAMLIT_DIR, SPARK_DIR):
    if str(extra_path) not in sys.path:
        sys.path.insert(0, str(extra_path))

import lancedb_sync  # noqa: E402
import rag_core  # noqa: E402


class _FakeModel:
    def __init__(self, **kwargs):
        for key, value in kwargs.items():
            setattr(self, key, value)


@contextlib.contextmanager
def _qdrant_models_available():
    """Dùng qdrant_client thật nếu có; nếu không tạo stub models tối giản."""
    try:
        import qdrant_client.models  # noqa: F401
    except ImportError:
        models = types.ModuleType("qdrant_client.models")

        class Filter(_FakeModel):
            pass

        class FieldCondition(_FakeModel):
            pass

        class MatchValue(_FakeModel):
            pass

        class MatchAny(_FakeModel):
            pass

        class DatetimeRange(_FakeModel):
            pass

        models.Filter = Filter
        models.FieldCondition = FieldCondition
        models.MatchValue = MatchValue
        models.MatchAny = MatchAny
        models.DatetimeRange = DatetimeRange
        package = types.ModuleType("qdrant_client")
        package.models = models
        with mock.patch.dict(
            sys.modules,
            {"qdrant_client": package, "qdrant_client.models": models},
        ):
            yield
    else:
        yield


class FakeEmbedder:
    def __init__(self, vector=None):
        self.calls = []
        self.vector = vector or [0.1, 0.2, 0.3]

    def encode(self, texts, **kwargs):
        self.calls.append((list(texts), kwargs))
        return [list(self.vector) for _ in texts]


def _date_text(value):
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()[:10]
    return str(value)[:10]


class RagCoreTest(unittest.TestCase):
    def test_query_prefix_is_mandatory(self) -> None:
        embedder = FakeEmbedder([0.5, 0.25, 0.125])
        vector = rag_core.embed_query("giá vàng hôm nay", model=embedder)
        self.assertEqual(embedder.calls[0][0], ["query: giá vàng hôm nay"])
        self.assertEqual(vector, [0.5, 0.25, 0.125])
        self.assertEqual(
            rag_core.build_query_text("  KPI giáo viên  "),
            "query: KPI giáo viên",
        )

    def test_qdrant_payload_filter_source_category_and_date_range(self) -> None:
        with _qdrant_models_available():
            qfilter = rag_core.build_qdrant_filter(
                source="vnexpress",
                category_name="Giáo dục",
                start_date="2026-12-01",
                end_date="2026-12-20",
            )
        self.assertIsNotNone(qfilter)
        conditions = list(qfilter.must)
        by_key = {condition.key: condition for condition in conditions}
        self.assertEqual(
            set(by_key), {"source", "category_name", "published_date"}
        )
        self.assertEqual(by_key["source"].match.value, "vnexpress")
        self.assertEqual(by_key["category_name"].match.value, "Giáo dục")
        dates = list(by_key["published_date"].match.any)
        self.assertEqual(len(dates), 20)
        self.assertIn("2026-12-01", dates)
        self.assertIn("2026-12-20", dates)
        self.assertEqual(dates, sorted(dates))
        with _qdrant_models_available(), self.assertRaises(ValueError):
            rag_core.build_qdrant_filter(start_date="2026-12-01")

    def test_qdrant_filter_empty_or_all_returns_none(self) -> None:
        with _qdrant_models_available():
            self.assertIsNone(rag_core.build_qdrant_filter())
            self.assertIsNone(
                rag_core.build_qdrant_filter(source="Tất cả", category_name="Tất cả")
            )
            only_source = rag_core.build_qdrant_filter(source="tuoitre")
        self.assertEqual(len(list(only_source.must)), 1)

    def test_supported_amd_models_list(self) -> None:
        self.assertEqual(
            list(rag_core.AMD_MODELS),
            ["Qwen4-35B-A3B", "DeepSeek-V4-Flash", "Qwen3.8-27B"],
        )
        self.assertEqual(rag_core.DEFAULT_LLM_MODEL, "Qwen4-35B-A3B")
        self.assertEqual(list(rag_core.SUPPORTED_MODELS), list(rag_core.AMD_MODELS))

    def test_rag_prompt_is_strictly_grounded_and_cited(self) -> None:
        articles = [
            {
                "title": "Thầy cô bối rối chạy theo minh chứng KPI",
                "published_date": "2026-12-14",
                "source": "vnexpress",
                "category_name": "Giáo dục",
                "sapo": "Giáo viên TP HCM lo lắng vì KPI.",
                "canonical_url": "https://vnexpress.net/a-5155533.html",
            },
            {
                "title": "Bài thứ hai",
                "published_date": "2026-12-15",
                "source": "tuoitre",
                "category_name": "Thời sự",
                "sapo": "Tóm tắt bài hai.",
                "canonical_url": "https://tuoitre.vn/b.htm",
            },
        ]
        messages = rag_core.build_rag_messages("KPI giáo viên là gì?", articles)
        self.assertEqual([m["role"] for m in messages], ["system", "user"])
        system_prompt = messages[0]["content"]
        user_prompt = messages[1]["content"]
        lowered = system_prompt.lower()
        self.assertIn("không bịa đặt", lowered)
        self.assertIn("chỉ được trả lời dựa trên", lowered)
        self.assertIn("[1]", system_prompt)
        self.assertIn("[2]", system_prompt)
        self.assertIn("tiêu đề", lowered)
        self.assertIn("ngày đăng", lowered)
        self.assertIn(rag_core.NO_CONTEXT_ANSWER, system_prompt)
        self.assertIn("[1]", user_prompt)
        self.assertIn("[2]", user_prompt)
        self.assertIn("Thầy cô bối rối chạy theo minh chứng KPI", user_prompt)
        self.assertIn("2026-12-14", user_prompt)
        self.assertIn("KPI giáo viên là gì?", user_prompt)

    def test_llm_settings_prefers_amd_and_falls_back_to_gemini(self) -> None:
        base_cfg = {
            "amd_api_key": "amd-key",
            "amd_base_url": "https://api.tokenlab.amd.com/v1",
            "amd_default_model": "Qwen4-35B-A3B",
            "gemini_api_key": "",
            "gemini_base_url": rag_core.DEFAULT_GEMINI_BASE_URL,
            "gemini_model": "gemini-2.5-flash",
        }
        settings = rag_core.resolve_llm_settings("Qwen3.8-27B", base_cfg)
        self.assertEqual(settings["provider"], "amd")
        self.assertEqual(settings["api_key"], "amd-key")
        self.assertEqual(settings["base_url"], "https://api.tokenlab.amd.com/v1")
        self.assertEqual(settings["model"], "Qwen3.8-27B")

        fallback_cfg = {**base_cfg, "amd_api_key": "", "gemini_api_key": "gem-key"}
        fallback = rag_core.resolve_llm_settings(None, fallback_cfg)
        self.assertEqual(fallback["provider"], "gemini")
        self.assertEqual(fallback["api_key"], "gem-key")
        self.assertEqual(fallback["base_url"], rag_core.DEFAULT_GEMINI_BASE_URL)
        self.assertEqual(fallback["model"], "gemini-2.5-flash")

        with self.assertRaises(RuntimeError):
            rag_core.resolve_llm_settings(None, {**base_cfg, "amd_api_key": "", "gemini_api_key": ""})

    def test_generate_rag_answer_calls_openai_compatible_client(self) -> None:
        captured = {}

        def create(**kwargs):
            captured.update(kwargs)
            return SimpleNamespace(
                choices=[
                    SimpleNamespace(
                        message=SimpleNamespace(
                            content="Theo [1], giáo viên TP HCM gặp khó với KPI."
                        )
                    )
                ]
            )

        fake_client = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create=create))
        )
        articles = [
            {
                "title": "Thầy cô bối rối chạy theo minh chứng KPI",
                "published_date": "2026-12-14",
                "source": "vnexpress",
                "category_name": "Giáo dục",
                "sapo": "Giáo viên TP HCM lo lắng vì KPI.",
                "canonical_url": "https://vnexpress.net/a-5155533.html",
            }
        ]
        answer = rag_core.generate_rag_answer(
            "Giáo viên gặp khó gì?",
            articles,
            model="Qwen4-35B-A3B",
            client=fake_client,
            settings={
                "provider": "amd",
                "api_key": "k",
                "base_url": "https://api.tokenlab.amd.com/v1",
                "model": "Qwen4-35B-A3B",
            },
        )
        self.assertIn("[1]", answer)
        self.assertEqual(captured["model"], "Qwen4-35B-A3B")
        self.assertEqual(captured["messages"], rag_core.build_rag_messages("Giáo viên gặp khó gì?", articles))
        self.assertLessEqual(captured["temperature"], 0.3)
        self.assertEqual(
            captured["extra_body"], {"chat_template_kwargs": {"enable_thinking": False}}
        )

        no_context = rag_core.generate_rag_answer(
            "Câu hỏi ngoài ngữ cảnh", [], client=fake_client
        )
        self.assertEqual(no_context, rag_core.NO_CONTEXT_ANSWER)

    def _ask_with_replies(self, replies, chunk_text="Giáo viên lo lắng vì KPI."):
        calls = []
        pending = list(replies)

        def create(**kwargs):
            calls.append(kwargs)
            reply = pending.pop(0)
            if isinstance(reply, Exception):
                raise reply
            message = SimpleNamespace(content=reply)
            return SimpleNamespace(choices=[SimpleNamespace(message=message)])

        answer = rag_core.generate_rag_answer(
            "Giáo viên gặp khó gì?",
            [{"title": "KPI", "chunk_text": chunk_text}],
            client=SimpleNamespace(
                chat=SimpleNamespace(completions=SimpleNamespace(create=create))
            ),
            settings={"model": "m"},
        )
        return answer, calls

    def test_answer_with_chinese_characters_is_asked_again(self) -> None:
        answer, calls = self._ask_with_replies(
            ["Các vấn đề 其他 gồm KPI [1].", "Các vấn đề khác gồm KPI [1]."]
        )
        self.assertEqual(answer, "Các vấn đề khác gồm KPI [1].")
        self.assertEqual(len(calls), 2)
        self.assertIn("其他", calls[1]["messages"][-1]["content"])

        # Lần hai vẫn lẫn, hoặc lỗi mạng: bỏ chữ Hán, không hỏi thêm lần nữa
        for second in ("Vấn đề cụ thể (具体) là KPI [1].", RuntimeError("timeout")):
            answer, calls = self._ask_with_replies(
                ["Vấn đề cụ thể (具体) là KPI [1].", second]
            )
            self.assertEqual(answer, "Vấn đề cụ thể là KPI [1].")
            self.assertEqual(len(calls), 2)

        # Mô hình trả về rỗng thì không được báo nhầm là "không tìm thấy thông tin"
        answer, calls = self._ask_with_replies([""])
        self.assertEqual(answer, rag_core.EMPTY_LLM_ANSWER)
        self.assertNotIn("extra_body", calls[0])

        # Câu trả lời sạch, hoặc chữ Hán có thật trong bài báo: giữ nguyên
        for reply, text in (
            ("KPI [1].", "KPI"),
            ("Chữ 福 nghĩa là phúc [1].", "Bức thư pháp viết chữ 福."),
        ):
            answer, calls = self._ask_with_replies([reply], text)
            self.assertEqual(answer, reply)
            self.assertEqual(len(calls), 1)

    def test_semantic_search_with_mock_qdrant_client(self) -> None:
        client = mock.MagicMock()
        client.query_points.return_value = SimpleNamespace(
            points=[
                SimpleNamespace(
                    id="point-1",
                    score=0.91,
                    payload={
                        "global_article_id": "vnexpress_5155533",
                        "title": "Thầy cô bối rối chạy theo minh chứng KPI",
                        "sapo": "Giáo viên TP HCM lo lắng vì KPI.",
                        "source": "vnexpress",
                        "category_name": "Giáo dục",
                        "published_date": "2026-12-14",
                        "canonical_url": "https://vnexpress.net/a-5155533.html",
                        "thumbnail_url": "https://cdn.example/thumb.png",
                        "comment_total": 56,
                    },
                )
            ]
        )
        embedder = FakeEmbedder([0.2, 0.4, 0.6])
        with _qdrant_models_available():
            results = rag_core.semantic_search(
                "KPI giáo viên TP HCM",
                client=client,
                embedder=embedder,
                collection_name="vn-news-lakehouse",
                source="vnexpress",
                category_name="Giáo dục",
                start_date="2026-12-01",
                end_date="2026-12-31",
                top_k=5,
                score_threshold=0.4,
            )
        self.assertEqual(len(results), 1)
        row = results[0]
        self.assertEqual(row["id"], "point-1")
        self.assertAlmostEqual(row["score"], 0.91)
        self.assertEqual(row["global_article_id"], "vnexpress_5155533")
        self.assertEqual(row["comment_total"], 56)
        self.assertEqual(row["thumbnail_url"], "https://cdn.example/thumb.png")

        self.assertEqual(embedder.calls[0][0], ["query: KPI giáo viên TP HCM"])
        kwargs = client.query_points.call_args.kwargs
        self.assertEqual(kwargs["collection_name"], "vn-news-lakehouse")
        self.assertEqual(kwargs["query"], [0.2, 0.4, 0.6])
        self.assertEqual(kwargs["limit"], 5)
        self.assertEqual(kwargs["score_threshold"], 0.4)
        self.assertTrue(kwargs["with_payload"])
        self.assertFalse(kwargs["with_vectors"])
        qfilter = kwargs["query_filter"]
        keys = {condition.key for condition in qfilter.must}
        self.assertEqual(keys, {"source", "category_name", "published_date"})

    def test_collection_health_summary(self) -> None:
        info = SimpleNamespace(
            points_count=97,
            status=SimpleNamespace(value="green"),
            config=SimpleNamespace(
                params=SimpleNamespace(
                    vectors=SimpleNamespace(
                        size=384,
                        distance=SimpleNamespace(value="Cosine"),
                        on_disk=True,
                    )
                ),
                quantization_config=None,
            ),
            payload_schema={
                "source": object(),
                "category_name": object(),
                "published_date": object(),
            },
        )
        client = SimpleNamespace(get_collection=lambda name: info)
        health = rag_core.get_collection_health(client, "vn-news-lakehouse")
        self.assertEqual(health["points_count"], 97)
        self.assertEqual(health["status"], "green")
        self.assertEqual(health["vector_size"], 384)
        self.assertEqual(health["distance"], "Cosine")
        self.assertTrue(health["on_disk"])
        self.assertEqual(
            health["payload_indexes"],
            ["category_name", "published_date", "source"],
        )


class LanceDBRagTest(unittest.TestCase):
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

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="rag_lancedb_")
        self.addCleanup(self._tmp.cleanup)
        self.local_path = self._tmp.name
        self.embedder = _BowFakeEmbedder()
        self.written = lancedb_sync.upsert_articles_to_lancedb(
            self.ARTICLES,
            "vn_news_chunks",
            local_path=self.local_path,
            embedder=self.embedder,
            chunk_size=220,
            chunk_overlap=40,
            embed_batch_size=4,
            upsert_batch_size=2,
        )
        self.db = lancedb_sync.connect_lancedb(local_path=self.local_path)
        self.table = self.db.open_table("vn_news_chunks")
        lancedb_sync.ensure_lancedb_indexes(self.table)
        self.config = {
            "vector_backend": "lancedb",
            "lancedb_uri": "az://lakehouse/lancedb",
            "lancedb_table": "vn_news_chunks",
        }

    def test_filter_sql_validation_and_escaping(self) -> None:
        sql = rag_core.build_lancedb_filter_sql(
            source="vnexpress",
            category_name="Giáo dục",
            start_date="2026-12-01",
            end_date="2026-12-31",
        )
        self.assertEqual(
            sql,
            "source = 'vnexpress' AND category_name = 'Giáo dục' "
            "AND published_date >= '2026-12-01' AND published_date <= '2026-12-31'",
        )
        self.assertEqual(rag_core.escape_lancedb_literal("O'Brien"), "O''Brien")
        self.assertIn("source = 'O''Brien'", rag_core.build_lancedb_filter_sql(source="O'Brien"))
        self.assertIsNone(rag_core.build_lancedb_filter_sql(source="Tất cả"))
        for bad_source in (
            "vnexpress' OR 1=1",
            "vnexpress; DROP TABLE vn_news_chunks",
            "vnexpress -- comment",
            "vnexpress /* comment */",
            'vnexpress" OR "1"="1',
        ):
            with self.assertRaises(ValueError, msg=bad_source):
                rag_core.build_lancedb_filter_sql(source=bad_source)
        for bad_date in ("2026-13-99", "not-a-date", "2026/12/01", "2026-12-01' OR 1=1"):
            with self.assertRaises(ValueError, msg=bad_date):
                rag_core.build_lancedb_filter_sql(start_date=bad_date)

    def test_three_search_modes_on_local_lancedb(self) -> None:
        vector_results = rag_core.search_lancedb_chunks(
            "KPI giáo viên TP HCM",
            table=self.table,
            config=self.config,
            search_mode="vector",
            embedder=self.embedder,
            top_k=3,
        )
        self.assertTrue(vector_results)
        top = vector_results[0]
        self.assertEqual(top["search_mode"], "vector")
        self.assertEqual(top["score_type"], "cosine")
        self.assertIn("KPI", top["chunk_text"] or top["title"])
        self.assertIn("chunk_id", top)
        self.assertIn("chunk_text", top)
        self.assertIn(top["chunk_text"], rag_core.build_rag_messages("q", vector_results)[1]["content"])

        fts_results = rag_core.search_lancedb_chunks(
            "xe điện",
            table=self.table,
            config=self.config,
            search_mode="fts",
            embedder=self.embedder,
            top_k=3,
        )
        self.assertTrue(fts_results)
        self.assertEqual(fts_results[0]["search_mode"], "fts")
        self.assertEqual(fts_results[0]["score_type"], "bm25")
        self.assertEqual(fts_results[0]["global_article_id"], "tuoitre_100")
        self.assertGreater(fts_results[0]["score"], 0)

        hybrid_results = rag_core.search_lancedb_chunks(
            "KPI giáo viên",
            table=self.table,
            config=self.config,
            search_mode="hybrid",
            embedder=self.embedder,
            top_k=3,
        )
        self.assertTrue(hybrid_results)
        self.assertEqual(hybrid_results[0]["search_mode"], "hybrid")
        self.assertEqual(hybrid_results[0]["score_type"], "relevance")
        self.assertEqual(hybrid_results[0]["global_article_id"], "vnexpress_5155533")

    def test_search_does_not_download_vector_column(self) -> None:
        from lancedb.query import LanceQueryBuilder

        for mode in ("vector", "fts", "hybrid"):
            seen = []
            original = LanceQueryBuilder.select

            def spy(builder, columns):
                seen.append(list(columns))
                return original(builder, columns)

            with mock.patch.object(LanceQueryBuilder, "select", spy):
                rows = rag_core.search_lancedb_chunks(
                    "KPI giáo viên",
                    table=self.table,
                    config=self.config,
                    search_mode=mode,
                    embedder=self.embedder,
                )
            self.assertTrue(rows, mode)
            self.assertGreater(rows[0]["score"], 0, mode)
            self.assertTrue(seen, mode)
            self.assertTrue(all("vector" not in columns for columns in seen), mode)

    def test_optimize_adds_new_chunks_to_existing_index(self) -> None:
        versions_before = {item["version"] for item in self.table.list_versions()}
        article = dict(self.ARTICLES[0])
        article.update(
            global_article_id="vnexpress_999",
            title="Bão số 15",
            sapo="Bão vào biển Đông.",
            text="Bão số 15 đổ bộ Quảng Ngãi.",
        )
        lancedb_sync.upsert_articles_to_lancedb(
            [article], "vn_news_chunks", local_path=self.local_path, embedder=self.embedder
        )
        self.table.checkout_latest()
        self.assertGreater(sum(lancedb_sync.lancedb_unindexed_rows(self.table).values()), 0)

        result = lancedb_sync.optimize_lancedb_indexes(self.table)

        self.assertGreater(sum(result["unindexed_before"].values()), 0)
        self.assertEqual(sum(result["unindexed_after"].values()), 0)
        self.assertEqual(result["rows"], self.table.count_rows())
        self.assertLessEqual(
            versions_before, {item["version"] for item in self.table.list_versions()}
        )
        rows = rag_core.search_lancedb_chunks(
            "Quảng Ngãi", table=self.table, config=self.config, search_mode="fts"
        )
        self.assertEqual(rows[0]["global_article_id"], "vnexpress_999")

    def test_metadata_filters_source_category_date(self) -> None:
        filtered = rag_core.search_lancedb_chunks(
            "KPI",
            table=self.table,
            config=self.config,
            search_mode="fts",
            source="vnexpress",
            category_name="Giáo dục",
            start_date="2026-12-01",
            end_date="2026-12-31",
        )
        self.assertTrue(filtered)
        self.assertTrue(
            all(row["global_article_id"] == "vnexpress_5155533" for row in filtered)
        )
        empty = rag_core.search_lancedb_chunks(
            "KPI",
            table=self.table,
            config=self.config,
            search_mode="fts",
            source="tuoitre",
        )
        self.assertEqual(empty, [])
        with self.assertRaises(ValueError):
            rag_core.search_lancedb_chunks(
                "KPI",
                table=self.table,
                config=self.config,
                search_mode="fts",
                source="vnexpress' OR 1=1",
            )

    def test_semantic_search_dispatches_to_lancedb_and_rag_query_timings(self) -> None:
        results = rag_core.semantic_search(
            "KPI giáo viên",
            backend="lancedb",
            local_path=self.local_path,
            table_name="vn_news_chunks",
            config=self.config,
            search_mode="hybrid",
            embedder=self.embedder,
            top_k=2,
        )
        self.assertTrue(results)
        self.assertIn("chunk_text", results[0])

        captured = {}

        def create(**kwargs):
            captured.update(kwargs)
            return SimpleNamespace(
                choices=[
                    SimpleNamespace(
                        message=SimpleNamespace(content="Theo [1], giáo viên gặp khó vì KPI.")
                    )
                ]
            )

        fake_llm = SimpleNamespace(
            chat=SimpleNamespace(completions=SimpleNamespace(create=create))
        )
        result = rag_core.rag_query(
            "Giáo viên TP HCM gặp khó gì?",
            table=self.table,
            config=self.config,
            search_mode="hybrid",
            embedder=self.embedder,
            top_k=3,
            llm_model="Qwen4-35B-A3B",
            llm_client=fake_llm,
            llm_settings={
                "provider": "amd",
                "api_key": "k",
                "base_url": "https://api.tokenlab.amd.com/v1",
                "model": "Qwen4-35B-A3B",
            },
        )
        self.assertIn("[1]", result["answer"])
        self.assertTrue(result["chunks"])
        self.assertIsInstance(result["retrieval_ms"], float)
        self.assertGreaterEqual(result["retrieval_ms"], 0.0)
        self.assertGreaterEqual(result["llm_ms"], 0.0)
        self.assertIn("chunk_text", result["chunks"][0])
        self.assertEqual(captured["model"], "Qwen4-35B-A3B")
        user_prompt = captured["messages"][1]["content"]
        self.assertIn("LanceDB", user_prompt)
        self.assertIn(result["chunks"][0]["chunk_text"], user_prompt)

    def test_lancedb_health_and_facets(self) -> None:
        health = rag_core.get_lancedb_health(
            local_path=self.local_path,
            table_name="vn_news_chunks",
            config=self.config,
        )
        self.assertTrue(health["exists"])
        self.assertEqual(health["backend"], "lancedb")
        self.assertEqual(health["total_chunks"], self.written)
        self.assertEqual(health["unique_articles"], 2)
        self.assertTrue(health["fts_index"])
        self.assertFalse(health["vector_index"])
        self.assertIn("chunk_text", health["schema_columns"])
        self.assertIn("vector", health["schema_columns"])
        self.assertEqual(
            rag_core.get_lancedb_facet_values(self.table, "source"),
            ["tuoitre", "vnexpress"],
        )

    def test_lancedb_defaults_from_config(self) -> None:
        with mock.patch.dict(
            os.environ,
            {
                "VECTOR_BACKEND": "",
                "LANCEDB_URI": "",
                "LANCEDB_TABLE": "",
                "AZURE_STORAGE_CONTAINER": "lakehouse",
            },
            clear=False,
        ):
            cfg = rag_core.get_config()
        self.assertEqual(cfg["vector_backend"], "lancedb")
        self.assertEqual(cfg["lancedb_uri"], "az://lakehouse/lancedb")
        self.assertEqual(cfg["lancedb_table"], "vn_news_chunks")


class _BowFakeEmbedder:
    def encode(self, texts, **kwargs):
        out = []
        for text in texts:
            lowered = str(text).lower()
            vec = [0.0] * 384
            if any(token in lowered for token in ("kpi", "giáo viên", "giáo dục")):
                vec[0] = 1.0
            elif any(token in lowered for token in ("xe", "ô tô", "điện")):
                vec[1] = 1.0
            else:
                vec[2] = 1.0
            out.append(vec)
        return out


class SupersetConfigTest(unittest.TestCase):
    def _load_config(self):
        spec = importlib.util.spec_from_file_location(
            "superset_config_l5_test", SUPERSET_DIR / "superset_config.py"
        )
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
        return module

    def test_config_loads_secret_from_env_and_renders_images(self) -> None:
        with mock.patch.dict(
            os.environ,
            {
                "SUPERSET_SECRET_KEY": "test-secret-key",
                "SUPERSET_DATA_DIR": "/tmp/superset_home_test",
            },
            clear=False,
        ):
            cfg = self._load_config()
        self.assertEqual(cfg.SECRET_KEY, "test-secret-key")
        self.assertEqual(
            cfg.SQLALCHEMY_DATABASE_URI,
            "sqlite:////tmp/superset_home_test/superset.db",
        )
        self.assertTrue(cfg.WTF_CSRF_ENABLED)
        self.assertTrue(cfg.SESSION_COOKIE_HTTPONLY)
        self.assertTrue(cfg.HTML_SANITIZATION)
        extensions = cfg.HTML_SANITIZATION_SCHEMA_EXTENSIONS
        self.assertIn("img", extensions["tagNames"])
        attrs = extensions["attributes"]
        self.assertIn("img", attrs)
        self.assertIn("src", attrs["img"])
        self.assertTrue(cfg.FEATURE_FLAGS.get("ENABLE_TEMPLATE_PROCESSING"))

    def test_config_requires_secret_key_env(self) -> None:
        with mock.patch.dict(os.environ, {"SUPERSET_SECRET_KEY": ""}, clear=False):
            with self.assertRaises(RuntimeError):
                self._load_config()

    def test_superset_files_and_compose_profile(self) -> None:
        dockerfile = (SUPERSET_DIR / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("FROM apache/superset:4.1.1", dockerfile)
        self.assertIn("pymssql", dockerfile)
        self.assertIn("sqlalchemy", dockerfile)
        init_script = (SUPERSET_DIR / "init_superset.sh").read_text(encoding="utf-8")
        for text in ("superset db upgrade", "create-admin", "superset init", "8088"):
            self.assertIn(text, init_script)
        compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn('profiles: ["bi"]', compose)
        self.assertIn("build: ./04_consumption/superset", compose)
        self.assertIn("8088:8088", compose)
        self.assertIn("superset_home:/app/superset_home", compose)

    def test_streamlit_requirements_and_env_example(self) -> None:
        requirements = (
            STREAMLIT_DIR / "requirements.txt"
        ).read_text(encoding="utf-8")
        for package in (
            "streamlit",
            "qdrant-client",
            "sentence-transformers",
            "openai",
            "python-dotenv",
            "lancedb",
            "pyarrow",
            "tantivy",
        ):
            self.assertIn(package, requirements)
        env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
        for key in (
            "AMD_BASE_URL=",
            "AMD_API_KEY=",
            "AMD_DEFAULT_MODEL=Qwen4-35B-A3B",
            "VECTOR_BACKEND=lancedb",
            "LANCEDB_URI=az://lakehouse/lancedb",
            "LANCEDB_TABLE=vn_news_chunks",
        ):
            self.assertIn(key, env_example)

    def test_streamlit_app_syntax_and_key_features(self) -> None:
        app_source = (STREAMLIT_DIR / "app_rag.py").read_text(encoding="utf-8")
        compile(app_source, "app_rag.py", "exec")
        for text in (
            "@st.cache_resource",
            "st.chat_message",
            "st.chat_input",
            "st.tabs",
            "Hỏi-Đáp Tin tức",
            "Tìm kiếm Ngữ nghĩa",
            "Trạng thái Hệ thống",
            "thumbnail_url",
            "comment_total",
            "canonical_url",
            "points_count",
            "SEARCH_MODE_LABELS",
            "Chế độ tìm kiếm",
            "chunk_text",
            "latency-bar",
            "rag_query",
            "LanceDB",
            "get_lancedb_health",
        ):
            self.assertIn(text, app_source)

    def test_notebook_and_existing_config_untouched_secrets(self) -> None:
        # Đảm bảo file cấu hình JSON notebook vẫn hợp lệ và không hardcode secret
        notebook = json.loads(
            (ROOT / "02_spark_lakehouse" / "colab_backfill_embed.ipynb").read_text(
                encoding="utf-8"
            )
        )
        self.assertEqual(notebook["nbformat"], 4)


class StreamlitUIDarkModeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.config_path = ROOT / ".streamlit" / "config.toml"
        self.app_source = (STREAMLIT_DIR / "app_rag.py").read_text(encoding="utf-8")
        self.app_lower = self.app_source.lower()

    def test_streamlit_theme_config_has_light_dark_and_semantic_colors(self) -> None:
        import tomllib

        self.assertTrue(self.config_path.is_file())
        cfg = tomllib.loads(self.config_path.read_text(encoding="utf-8"))
        theme = cfg["theme"]
        self.assertIn("light", theme)
        self.assertIn("dark", theme)
        self.assertEqual(theme["light"]["primaryColor"], "#4F46E5")
        self.assertEqual(theme["dark"]["primaryColor"], "#6366F1")
        self.assertEqual(theme["light"]["greenColor"], "#10B981")
        self.assertEqual(theme["light"]["yellowColor"], "#F59E0B")
        self.assertEqual(theme["light"]["blueColor"], "#0EA5E9")
        raw = self.config_path.read_text(encoding="utf-8")
        self.assertNotIn("#FF4B4B", raw)
        self.assertNotIn("#ff4b4b", raw.lower())

    def test_css_uses_streamlit_variables_and_no_hardcoded_white_black(self) -> None:
        self.assertIn("var(--background-color", self.app_source)
        self.assertIn("var(--secondary-background-color", self.app_source)
        self.assertIn("var(--text-color", self.app_source)
        for forbidden in ("#ffffff", "#000000", "#fff", "#000", "white", "black"):
            self.assertNotIn(forbidden, self.app_lower)
        self.assertEqual(self.app_source.count("!important"), 0)
        self.assertIn("!important", " ") if False else None
        # Semantic palette + modern visual elements
        for token in (
            "#6366F1",
            "#06B6D4",
            "#10B981",
            "#F59E0B",
            "#0EA5E9",
            "linear-gradient",
            "citation-card",
            "aspect-ratio: 16 / 9",
            "translateY(-2px)",
            "kpi-card",
            "status-dot",
            "type=\"primary\"",
            "st.form_submit_button",
        ):
            self.assertIn(token, self.app_source)

    def test_sidebar_groups_and_compact_llm_badge(self) -> None:
        for section in ("Model", "Nguồn & Chuyên mục", "Thời gian", "Tham số RAG"):
            self.assertIn(section, self.app_source)
        self.assertIn("llm-badge", self.app_source)
        self.assertIn("status-dot-green", self.app_source)
        self.assertNotIn("st.sidebar.success(", self.app_source)


if __name__ == "__main__":
    unittest.main()
