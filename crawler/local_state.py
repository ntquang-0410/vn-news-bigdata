"""SQLite nhẹ lưu các bài local crawler đã cào xong (kể cả bài đã xoá khỏi ổ tạm)."""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any, Iterable

try:
    from .paths import DEFAULT_STATE_DB
    from .utils import utc_now_iso
except ImportError:  # pragma: no cover
    from paths import DEFAULT_STATE_DB  # type: ignore[no-redef]
    from utils import utc_now_iso  # type: ignore[no-redef]


class LocalSeenStore:
    def __init__(self, db_path: str | Path = DEFAULT_STATE_DB) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            str(self.db_path), timeout=30.0, check_same_thread=False
        )
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS crawled_articles (
                    article_id TEXT PRIMARY KEY,
                    url TEXT,
                    source TEXT,
                    crawled_at TEXT,
                    category_slug TEXT,
                    category_name TEXT,
                    category_url TEXT
                )
                """
            )
            columns = {
                str(row[1])
                for row in self._conn.execute(
                    "PRAGMA table_info(crawled_articles)"
                ).fetchall()
            }
            for column in ("category_slug", "category_name", "category_url"):
                if column not in columns:
                    self._conn.execute(
                        f"ALTER TABLE crawled_articles ADD COLUMN {column} TEXT"
                    )
            self._conn.commit()

    def seen_ids(self, article_ids: Iterable[str]) -> set[str]:
        ids = [str(a) for a in article_ids if a]
        found: set[str] = set()
        with self._lock:
            for start in range(0, len(ids), 500):
                chunk = ids[start : start + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = self._conn.execute(
                    f"SELECT article_id FROM crawled_articles WHERE article_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                found.update(row[0] for row in rows)
        return found

    def mark_many(self, records: Iterable[dict[str, Any]]) -> int:
        timestamp = utc_now_iso()
        rows = []
        for record in records:
            article_id = str(record.get("article_id", "") or "")
            if not article_id:
                continue
            category = record.get("category")
            category_dict = category if isinstance(category, dict) else {}
            rows.append(
                (
                    article_id,
                    str(record.get("url", "") or ""),
                    str(record.get("source", "") or ""),
                    str(record.get("crawled_at", "") or timestamp),
                    str(
                        record.get("category_slug", "")
                        or category_dict.get("slug", "")
                        or ""
                    ),
                    str(
                        record.get("category_name", "")
                        or category_dict.get("name", "")
                        or ""
                    ),
                    str(
                        record.get("category_url", "")
                        or category_dict.get("url", "")
                        or ""
                    ),
                )
            )
        if not rows:
            return 0
        with self._lock:
            self._conn.executemany(
                """
                INSERT INTO crawled_articles (
                    article_id, url, source, crawled_at,
                    category_slug, category_name, category_url
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(article_id) DO UPDATE SET
                    url = excluded.url,
                    source = excluded.source,
                    crawled_at = excluded.crawled_at,
                    category_slug = COALESCE(
                        NULLIF(crawled_articles.category_slug, ''),
                        excluded.category_slug
                    ),
                    category_name = COALESCE(
                        NULLIF(crawled_articles.category_name, ''),
                        excluded.category_name
                    ),
                    category_url = COALESCE(
                        NULLIF(crawled_articles.category_url, ''),
                        excluded.category_url
                    )
                """,
                rows,
            )
            self._conn.commit()
        return len(rows)

    def mark(self, record: dict[str, Any]) -> int:
        return self.mark_many([record])

    def count(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM crawled_articles"
            ).fetchone()
        return int(row[0]) if row else 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()
