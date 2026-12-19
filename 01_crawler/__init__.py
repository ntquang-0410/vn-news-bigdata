"""Vietnam News crawler.

Gồm 2 phần:
- Crawler local (extractor, comments, categories, pipeline, ...) cho trích xuất
  toàn bộ thông tin thô của bài báo / category.
- Lakehouse crawler (config, storage, scraper, main) cho container Docker:
  RSS/backfill/replay -> Kafka + Parquet trên RustFS.
"""

__version__ = "2.0.0"
