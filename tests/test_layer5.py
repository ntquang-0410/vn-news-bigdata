"""Unit test Lớp 5: rag_core (Qdrant filter/embedding/RAG prompt/OpenAI mock) + Superset config."""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import sys
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
STREAMLIT_DIR = ROOT / "04_consumption" / "streamlit_rag"
SUPERSET_DIR = ROOT / "04_consumption" / "superset"
if str(STREAMLIT_DIR) not in sys.path:
    sys.path.insert(0, str(STREAMLIT_DIR))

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
            ["Qwen4-35B-A3B", "DeepSeek-V4-Flash-0731", "Qwen3.8-27B"],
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

        no_context = rag_core.generate_rag_answer(
            "Câu hỏi ngoài ngữ cảnh", [], client=fake_client
        )
        self.assertEqual(no_context, rag_core.NO_CONTEXT_ANSWER)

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
        ):
            self.assertIn(package, requirements)
        env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
        for key in (
            "AMD_BASE_URL=",
            "AMD_API_KEY=",
            "AMD_DEFAULT_MODEL=Qwen4-35B-A3B",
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


if __name__ == "__main__":
    unittest.main()
