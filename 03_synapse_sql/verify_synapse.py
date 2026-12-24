#!/usr/bin/env python3
"""Kiểm tra kết nối Azure Synapse Serverless SQL và đếm dòng 7 view Delta.

Đọc cấu hình từ biến môi trường hoặc file ``.env`` ở thư mục gốc repo:
    SYNAPSE_SQL_ENDPOINT, SYNAPSE_SQL_DATABASE,
    SYNAPSE_SQL_USER, SYNAPSE_SQL_PASSWORD

Cách dùng:
    pip install pymssql
    python 03_synapse_sql/verify_synapse.py

Mọi truy vấn là static/allowlist (không nối chuỗi input người dùng); script
không bao giờ in password hoặc secret ra màn hình.
"""

from __future__ import annotations

import argparse
import os
import re
import socket
import sys
from pathlib import Path
from typing import Any, Mapping

REPO_ROOT = Path(__file__).resolve().parent.parent

# Static allowlist: key -> câu truy vấn parameterized/static, không nối input
VIEW_QUERIES: dict[str, str] = {
    "silver.articles": "SELECT COUNT(*) AS row_count FROM [silver].[articles]",
    "silver.article_images": "SELECT COUNT(*) AS row_count FROM [silver].[article_images]",
    "silver.article_tags": "SELECT COUNT(*) AS row_count FROM [silver].[article_tags]",
    "silver.article_comments": "SELECT COUNT(*) AS row_count FROM [silver].[article_comments]",
    "gold.daily_metrics": "SELECT COUNT(*) AS row_count FROM [gold].[daily_metrics]",
    "gold.top_engagement": "SELECT COUNT(*) AS row_count FROM [gold].[top_engagement]",
    "gold.tfidf_keywords": "SELECT COUNT(*) AS row_count FROM [gold].[tfidf_keywords]",
}

ENV_KEYS = (
    "SYNAPSE_SQL_ENDPOINT",
    "SYNAPSE_SQL_DATABASE",
    "SYNAPSE_SQL_USER",
    "SYNAPSE_SQL_PASSWORD",
)

_VALID_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def parse_env_file(path: str | Path) -> dict[str, str]:
    """Đọc ``.env`` đơn giản, bỏ qua dòng lỗi (ví dụ key có khoảng trắng)."""
    values: dict[str, str] = {}
    env_path = Path(path)
    if not env_path.is_file():
        return values
    for raw_line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        raw_key, raw_value = line.split("=", 1)
        key = raw_key.strip()
        if not _VALID_KEY_RE.match(key):
            continue
        # Bỏ qua key có khoảng trắng bất thường kiểu "AMD_API_KEY =..."
        if raw_key != raw_key.rstrip():
            continue
        value = raw_value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        values[key] = value
    return values


def get_config(env_path: str | Path | None = None) -> dict[str, str]:
    """Lấy cấu hình Synapse: ưu tiên env quá trình, fallback file ``.env``."""
    file_values = parse_env_file(env_path or (REPO_ROOT / ".env"))
    config: dict[str, str] = {}
    for key in ENV_KEYS:
        config[key] = (os.getenv(key) or file_values.get(key) or "").strip()
    return config


def check_tcp_port(host: str, port: int = 1433, timeout: float = 8.0) -> tuple[bool, str]:
    """Kiểm tra cổng TCP 1433 trước khi mở kết nối TDS."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, f"TCP {host}:{port} OK"
    except OSError as exc:
        return False, f"TCP {host}:{port} FAILED: {exc}"


def connect_synapse(config: Mapping[str, str], timeout: int = 30):
    """Mở kết nối pymssql tới Azure Synapse Serverless SQL."""
    try:
        import pymssql  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "Thiếu pymssql. Cài bằng: pip install pymssql"
        ) from exc
    return pymssql.connect(
        server=config["SYNAPSE_SQL_ENDPOINT"],
        port=1433,
        user=config["SYNAPSE_SQL_USER"],
        password=config["SYNAPSE_SQL_PASSWORD"],
        database=config["SYNAPSE_SQL_DATABASE"],
        timeout=timeout,
        login_timeout=timeout,
        charset="UTF-8",
        as_dict=True,
    )


def verify_views(connection: Any) -> dict[str, int | None]:
    """Chạy SELECT COUNT(*) trên 7 view và trả về kết quả theo tên view."""
    results: dict[str, int | None] = {}
    cursor = connection.cursor()
    try:
        for view_name, sql in VIEW_QUERIES.items():
            try:
                cursor.execute(sql)
                row = cursor.fetchone()
                if isinstance(row, Mapping):
                    count = row.get("row_count")
                elif isinstance(row, (tuple, list)):
                    count = row[0] if row else None
                else:
                    count = getattr(row, "row_count", row)
                results[view_name] = int(count) if count is not None else None
                print(f"  OK   {view_name}: {results[view_name]} rows")
            except Exception as exc:  # noqa: BLE001 - báo từng view rồi tiếp tục
                results[view_name] = None
                print(f"  FAIL {view_name}: {exc}")
    finally:
        cursor.close()
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Kiểm tra kết nối Synapse Serverless SQL và 7 Delta views"
    )
    parser.add_argument(
        "--env-file",
        default=str(REPO_ROOT / ".env"),
        help="Đường dẫn file .env (mặc định .env ở thư mục gốc repo)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=30,
        help="Timeout (giây) cho kết nối/T-SQL (mặc định 30)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config = get_config(args.env_file)
    missing = [k for k in ENV_KEYS if not config.get(k)]
    if missing:
        print(
            "Thiếu cấu hình Synapse trong .env/biến môi trường: "
            + ", ".join(missing),
            file=sys.stderr,
        )
        return 2

    host = config["SYNAPSE_SQL_ENDPOINT"]
    print(f"Synapse endpoint: {host}:1433")
    print(f"Database: {config['SYNAPSE_SQL_DATABASE']}")

    ok, message = check_tcp_port(host, 1433, timeout=min(10, args.timeout))
    print(f"  {message}")
    if not ok:
        return 1

    try:
        connection = connect_synapse(config, timeout=args.timeout)
    except Exception as exc:  # noqa: BLE001
        print(f"Kết nối Synapse thất bại: {exc}", file=sys.stderr)
        return 1

    try:
        print("Đang kiểm tra 7 Delta views:")
        results = verify_views(connection)
    finally:
        connection.close()

    failed = [name for name, count in results.items() if count is None]
    if failed:
        print(
            "Có view lỗi: " + ", ".join(failed),
            file=sys.stderr,
        )
        return 1
    print(f"PASS: tất cả {len(results)} view truy vấn thành công.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
