"""Unit test Lớp 3 & 4: Synapse Delta views SQL, verify_synapse.py và Colab notebook."""

from __future__ import annotations

import importlib.util
import json
import re
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "03_synapse_sql"
VIEWS_SQL = SQL_DIR / "create_delta_views.sql"
DEMO_SQL = SQL_DIR / "demo_queries.sql"
VERIFY_PY = SQL_DIR / "verify_synapse.py"
README = SQL_DIR / "README.md"
NOTEBOOK = ROOT / "02_spark_lakehouse" / "colab_backfill_embed.ipynb"


def load_verify_module():
    spec = importlib.util.spec_from_file_location("verify_synapse", VERIFY_PY)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class CreateDeltaViewsSqlTest(unittest.TestCase):
    def setUp(self) -> None:
        self.sql = VIEWS_SQL.read_text(encoding="utf-8")
        self.lower = self.sql.lower()

    def test_database_schemas_and_utf8_collation(self) -> None:
        self.assertIn("vn_news_lakehouse", self.sql)
        self.assertIn("Latin1_General_100_BIN2_UTF8", self.sql)
        self.assertIn("CREATE DATABASE [vn_news_lakehouse]", self.sql)
        for schema in ("bronze", "silver", "gold"):
            self.assertIn(f"CREATE SCHEMA [{schema}]", self.sql)
        self.assertIn("USE [vn_news_lakehouse]", self.sql)

    def test_exactly_seven_delta_views_with_expected_names(self) -> None:
        pattern = re.compile(
            r"CREATE\s+OR\s+ALTER\s+VIEW\s+\[?(silver|gold)\]?\.\[?([a-z_]+)\]?",
            re.IGNORECASE,
        )
        found = {(schema.lower(), name.lower()) for schema, name in pattern.findall(self.sql)}
        expected = {
            ("silver", "articles"),
            ("silver", "article_images"),
            ("silver", "article_tags"),
            ("silver", "article_comments"),
            ("gold", "daily_metrics"),
            ("gold", "top_engagement"),
            ("gold", "tfidf_keywords"),
        }
        self.assertEqual(found, expected)
        self.assertEqual(len(found), 7)

        delta_markers = re.findall(r"FORMAT\s*=\s*'DELTA'", self.sql, re.IGNORECASE)
        self.assertEqual(len(delta_markers), 7)
        bulk_urls = re.findall(
            r"OPENROWSET\(\s*BULK\s*'(https://[^']+)'\s*,\s*FORMAT\s*=\s*'DELTA'\s*\)",
            self.sql,
            re.IGNORECASE,
        )
        self.assertEqual(len(bulk_urls), 7)
        for url in bulk_urls:
            self.assertTrue(
                url.startswith("https://ntquang0410.dfs.core.windows.net/lakehouse/"),
                url,
            )
        for table in (
            "silver/articles/",
            "silver/article_images/",
            "silver/article_tags/",
            "silver/article_comments/",
            "gold/daily_metrics/",
            "gold/top_engagement/",
            "gold/tfidf_keywords/",
        ):
            self.assertIn(
                f"https://ntquang0410.dfs.core.windows.net/lakehouse/{table}",
                self.sql,
            )

    def test_no_raw_html_or_select_star_and_has_security_notes(self) -> None:
        self.assertNotIn("raw_html", self.lower)
        self.assertNotIn("select *", self.lower)
        self.assertIn("MASTER KEY", self.sql)
        self.assertIn("DATABASE SCOPED CREDENTIAL", self.sql)
        self.assertIn("Storage Blob Data Contributor", self.sql)
        self.assertIn("Managed Identity", self.sql)


class DemoQueriesSqlTest(unittest.TestCase):
    def setUp(self) -> None:
        self.sql = DEMO_SQL.read_text(encoding="utf-8")
        self.lower = self.sql.lower()

    def test_six_demo_queries_cover_all_views(self) -> None:
        self.assertEqual(len(re.findall(r"--\s*[1-6]\)", self.sql)), 6)
        for name in (
            "[silver].[articles]",
            "[silver].[article_images]",
            "[silver].[article_tags]",
            "[silver].[article_comments]",
            "[gold].[daily_metrics]",
            "[gold].[top_engagement]",
            "[gold].[tfidf_keywords]",
        ):
            self.assertIn(name, self.sql)
        self.assertIn("vnexpress_5155533", self.sql)
        self.assertIn("thumbnail_url", self.sql)
        self.assertIn("thumbnail_url", self.sql.lower())
        self.assertIn("USE [vn_news_lakehouse]", self.sql)
        self.assertNotIn("raw_html", self.lower)
        self.assertNotIn("select *", self.lower)


class VerifySynapseScriptTest(unittest.TestCase):
    def test_module_has_static_queries_and_env_parsing(self) -> None:
        module = load_verify_module()
        self.assertEqual(len(module.VIEW_QUERIES), 7)
        self.assertEqual(
            set(module.VIEW_QUERIES),
            {
                "silver.articles",
                "silver.article_images",
                "silver.article_tags",
                "silver.article_comments",
                "gold.daily_metrics",
                "gold.top_engagement",
                "gold.tfidf_keywords",
            },
        )
        for sql in module.VIEW_QUERIES.values():
            self.assertIn("SELECT COUNT(*) AS row_count", sql)
            self.assertNotIn("{", sql)
        source = VERIFY_PY.read_text(encoding="utf-8")
        self.assertIn("pymssql", source)
        self.assertIn("1433", source)
        for key in (
            "SYNAPSE_SQL_ENDPOINT",
            "SYNAPSE_SQL_DATABASE",
            "SYNAPSE_SQL_USER",
            "SYNAPSE_SQL_PASSWORD",
        ):
            self.assertIn(key, source)

    def test_parse_env_file_handles_quotes_and_skips_malformed_keys(self) -> None:
        module = load_verify_module()
        with tempfile.TemporaryDirectory() as tmp:
            env = Path(tmp) / ".env"
            env.write_text(
                "\n".join(
                    [
                        "# comment",
                        'SYNAPSE_SQL_ENDPOINT="my-ws-ondemand.sql.azuresynapse.net"',
                        "SYNAPSE_SQL_DATABASE=vn_news_lakehouse",
                        "SYNAPSE_SQL_USER='sqladminuser'",
                        "SYNAPSE_SQL_PASSWORD=p@ss=word#1",
                        "BAD KEY =ignored",
                        "AMD_API_KEY =ignored-too",
                        "EMPTY=",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            parsed = module.parse_env_file(env)
        self.assertEqual(
            parsed["SYNAPSE_SQL_ENDPOINT"],
            "my-ws-ondemand.sql.azuresynapse.net",
        )
        self.assertEqual(parsed["SYNAPSE_SQL_DATABASE"], "vn_news_lakehouse")
        self.assertEqual(parsed["SYNAPSE_SQL_USER"], "sqladminuser")
        self.assertEqual(parsed["SYNAPSE_SQL_PASSWORD"], "p@ss=word#1")
        self.assertNotIn("BAD KEY", parsed)
        self.assertNotIn("AMD_API_KEY", parsed)
        self.assertEqual(parsed["EMPTY"], "")

    def test_parser_accepts_env_file_option(self) -> None:
        module = load_verify_module()
        parser = module.build_parser()
        args = parser.parse_args(["--env-file", "/tmp/custom.env", "--timeout", "12"])
        self.assertEqual(args.env_file, "/tmp/custom.env")
        self.assertEqual(args.timeout, 12)


class ColabNotebookTest(unittest.TestCase):
    def setUp(self) -> None:
        self.raw = NOTEBOOK.read_text(encoding="utf-8")
        self.nb = json.loads(self.raw)
        code_cells = [
            c["source"] if isinstance(c["source"], str) else "".join(c["source"])
            for c in self.nb["cells"]
            if c["cell_type"] == "code"
        ]
        self.code = "\n".join(code_cells)

    def test_valid_nbformat_and_gpu_t4_metadata(self) -> None:
        self.assertEqual(self.nb["nbformat"], 4)
        self.assertIn("cells", self.nb)
        self.assertGreaterEqual(len(self.nb["cells"]), 5)
        self.assertEqual(self.nb["metadata"].get("accelerator"), "GPU")
        self.assertEqual(
            self.nb["metadata"].get("colab", {}).get("gpuType"), "T4"
        )

    def test_notebook_uses_deltalake_pyarrow_only_needed_columns(self) -> None:
        self.assertIn("from deltalake import DeltaTable", self.code)
        self.assertIn("import pyarrow as pa", self.code)
        self.assertIn("silver/articles", self.code)
        self.assertIn("AZURE_STORAGE_ACCOUNT", self.code)
        self.assertIn("ntquang0410", self.code)
        self.assertIn("lakehouse", self.code)
        self.assertIn("REQUIRED_COLUMNS", self.code)
        for col in (
            "global_article_id",
            "title",
            "sapo",
            "text",
            "source",
            "category_name",
            "published_date",
            "canonical_url",
            "thumbnail_url",
            "comment_total",
        ):
            self.assertIn(f'"{col}"', self.code)
        self.assertNotIn("raw_html", self.code.lower())

    def test_notebook_lancedb_chunk_embed_resume_and_indexes(self) -> None:
        self.assertIn("intfloat/multilingual-e5-small", self.code)
        self.assertIn("import lancedb", self.code)
        self.assertIn("LANCEDB_URI", self.code)
        self.assertIn("LANCEDB_TABLE", self.code)
        self.assertIn('"vn_news_chunks"', self.code)
        self.assertIn("az://{AZURE_STORAGE_CONTAINER}/lancedb", self.code)
        self.assertIn("EMBED_BATCH_SIZE = 256", self.code)
        self.assertIn("UPSERT_BATCH_SIZE = 500", self.code)
        self.assertIn("upsert_batch_size = 500", self.code)
        self.assertIn("chunk_article_text", self.code)
        self.assertIn("merge_insert(\"chunk_id\")", self.code)
        self.assertIn("when_matched_update_all", self.code)
        self.assertIn("when_not_matched_insert_all", self.code)
        self.assertIn("passage: [", self.code)
        self.assertIn("existing_article_ids", self.code)
        self.assertIn("SOURCE_FILTER", self.code)
        self.assertIn("to_pyarrow_dataset", self.code)
        self.assertIn(".to_batches(", self.code)
        self.assertIn("batch_size=ROW_BATCH_SIZE", self.code)
        self.assertIn("ROW_BATCH_SIZE = 2000", self.code)
        self.assertNotIn("arrow_table.to_pyarrow_table", self.code)
        self.assertIn("tqdm", self.code)
        self.assertIn("ensure_lancedb_indexes", self.code)
        self.assertIn("create_fts_index", self.code)
        self.assertIn("create_index", self.code)
        self.assertIn("IVF_PQ", self.code)
        self.assertNotIn("PointStruct", self.code)
        self.assertNotIn("QDRANT_API_KEY", self.code)
        for field in (
            "global_article_id",
            "title",
            "sapo",
            "source",
            "category_name",
            "published_date",
            "canonical_url",
            "thumbnail_url",
            "comment_total",
        ):
            self.assertIn(f'"{field}"', self.code)

    def test_all_code_cells_are_valid_python_syntax(self) -> None:
        for idx, cell in enumerate(self.nb["cells"]):
            if cell["cell_type"] != "code":
                continue
            source = cell["source"] if isinstance(cell["source"], str) else "".join(cell["source"])
            compile(source, f"notebook_cell_{idx}", "exec")


class SynapseReadmeTest(unittest.TestCase):
    def test_readme_mentions_wiring_and_permissions(self) -> None:
        text = README.read_text(encoding="utf-8")
        self.assertIn("create_delta_views.sql", text)
        self.assertIn("demo_queries.sql", text)
        self.assertIn("verify_synapse.py", text)
        self.assertIn("Storage Blob Data Contributor", text)
        self.assertIn("MASTER KEY", text)
        self.assertIn("DATABASE SCOPED CREDENTIAL", text)
        self.assertIn("mssql+pymssql", text)


if __name__ == "__main__":
    unittest.main()
