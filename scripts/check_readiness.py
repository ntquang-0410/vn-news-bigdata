#!/usr/bin/env python3
"""Kiểm tra độ sẵn sàng crawl hàng loạt liên tục + đồng bộ Drive.

Kiểm tra:
- Python, thư viện, file nguồn, unit tests
- Dung lượng/quyền ghi, output hiện có, category inventory
- Kết nối 3 trang báo, RSS mẫu, sitemap
- Docker, Kafka, RustFS (cho container lakehouse)
- Backend Drive (rclone / thư mục Google Drive đã mount)

Kết quả ghi ra output/readiness_report.json và in bảng tóm tắt.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import shutil
import socket
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from crawler.paths import (  # noqa: E402
    DEFAULT_OUTPUT_DIR,
    DEFAULT_STAGING_DIR,
)

import feedparser  # noqa: E402
import httpx  # noqa: E402

try:
    from crawler.config import (  # noqa: E402
        ALL_SOURCES,
        KAFKA_BROKER,
        KAFKA_TOPIC,
        S3_BUCKET,
        S3_ENDPOINT,
        SOURCE_CONFIGS,
        STATE_DB_PATH,
        get_source_config,
    )
except Exception:  # pragma: no cover - fallback nếu config lỗi
    ALL_SOURCES = ("vnexpress", "tuoitre", "dantri")
    KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
    KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "vn_news_raw")
    S3_BUCKET = os.getenv("S3_BUCKET", "lakehouse")
    S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://rustfs:9000")
    STATE_DB_PATH = os.getenv("STATE_DB_PATH", "/workspace/state/seen_urls.db")
    SOURCE_CONFIGS = {}
    get_source_config = None  # type: ignore[assignment]

from drive_common import detect_drive_backend  # noqa: E402

logger = logging.getLogger("readiness")

UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
REQUIRED_MODULES = (
    "httpx",
    "bs4",
    "lxml",
    "feedparser",
    "kafka",
    "boto3",
    "pyarrow",
    "polars",
    "tenacity",
)
REQUIRED_FILES = (
    "layer1_ingestion/crawler/main.py",
    "layer1_ingestion/crawler/config.py",
    "layer1_ingestion/crawler/compact.py",
    "layer1_ingestion/crawler/packer.py",
    "layer1_ingestion/crawler/adls_storage.py",
    "layer1_ingestion/crawler/storage.py",
    "layer1_ingestion/crawler/scraper.py",
    "layer1_ingestion/crawler/Dockerfile",
    "layer1_ingestion/crawler/requirements.txt",
    "layer1_ingestion/docker-compose.yml",
    "crawl_categories.py",
    "layer1_ingestion/crawler/categories.py",
    "layer1_ingestion/crawler/category_cli.py",
    "scripts/sync_to_drive.py",
    "scripts/run_bulk_continuous.py",
)


def now_iso() -> str:
    return datetime.now(timezone(timedelta(hours=7))).isoformat(timespec="seconds")


def add_check(
    checks: list[dict[str, Any]],
    name: str,
    status: str,
    detail: str,
    *,
    group: str = "general",
) -> None:
    checks.append(
        {
            "name": name,
            "group": group,
            "status": status,
            "detail": detail,
        }
    )
    logger.info("[%s] %-24s %s", status, name, detail)


def check_python(checks: list[dict[str, Any]]) -> None:
    version = sys.version_info
    if version >= (3, 10):
        add_check(checks, "python_version", "PASS", sys.version.split()[0], group="core")
    else:
        add_check(checks, "python_version", "FAIL", f"Cần Python >= 3.10, hiện tại {sys.version}", group="core")

    missing: list[str] = []
    for module in REQUIRED_MODULES:
        try:
            __import__(module)
        except Exception:  # noqa: BLE001
            missing.append(module)
    if missing:
        add_check(
            checks,
            "python_modules",
            "FAIL",
            f"Thiếu thư viện: {', '.join(missing)} (cài: pip install -r crawler/requirements.txt)",
            group="core",
        )
    else:
        add_check(checks, "python_modules", "PASS", f"Đủ {len(REQUIRED_MODULES)} thư viện", group="core")


def check_files(checks: list[dict[str, Any]]) -> None:
    missing = [rel for rel in REQUIRED_FILES if not (ROOT / rel).exists()]
    if missing:
        add_check(checks, "repo_files", "FAIL", f"Thiếu file: {', '.join(missing)}", group="core")
    else:
        add_check(checks, "repo_files", "PASS", f"Đủ {len(REQUIRED_FILES)} file quan trọng", group="core")


def check_tests(checks: list[dict[str, Any]]) -> None:
    try:
        result = subprocess.run(
            [sys.executable, "-m", "unittest", "discover", "-s", "tests"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )
    except Exception as exc:  # noqa: BLE001
        add_check(checks, "unit_tests", "WARN", f"Không chạy được tests: {exc}", group="core")
        return
    tail = (result.stderr or result.stdout or "").strip().splitlines()
    summary = tail[-3:] if tail else []
    if result.returncode == 0:
        add_check(checks, "unit_tests", "PASS", " | ".join(summary), group="core")
    else:
        add_check(checks, "unit_tests", "FAIL", " | ".join(summary), group="core")


def check_disk(checks: list[dict[str, Any]], output_dir: Path) -> None:
    # Đo dung lượng trên chính ổ chứa output (có thể là ổ ngoài /run/media/...)
    probe_dir = output_dir if output_dir.exists() else output_dir.parent
    while not probe_dir.exists() and probe_dir != probe_dir.parent:
        probe_dir = probe_dir.parent
    usage = shutil.disk_usage(probe_dir if probe_dir.exists() else ROOT)
    free_gb = usage.free / (1024**3)
    if free_gb >= 10:
        status = "PASS"
    elif free_gb >= 2:
        status = "WARN"
    else:
        status = "FAIL"
    add_check(
        checks,
        "disk_space",
        status,
        f"Còn trống {free_gb:.1f} GB / {usage.total / 1024**3:.1f} GB tại {probe_dir}",
        group="core",
    )
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        probe = output_dir / ".write_test"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink()
        add_check(checks, "output_writable", "PASS", f"Ghi được vào {output_dir}", group="core")
    except Exception as exc:  # noqa: BLE001
        add_check(checks, "output_writable", "FAIL", f"Không ghi được {output_dir}: {exc}", group="core")


def check_network(checks: list[dict[str, Any]]) -> None:
    headers = {"User-Agent": UA, "Accept-Language": "vi-VN,vi;q=0.9"}
    homes = {
        "vnexpress": "https://vnexpress.net/",
        "tuoitre": "https://tuoitre.vn/",
        "dantri": "https://dantri.com.vn/",
    }
    site_details: list[str] = []
    failed_sites: list[str] = []

    with httpx.Client(headers=headers, timeout=12.0, follow_redirects=True) as client:
        for source, url in homes.items():
            try:
                response = client.get(url)
                ok = response.status_code == 200 and len(response.content) > 5000
                site_details.append(f"{source}:{response.status_code}/{len(response.content)//1024}KB")
                if not ok:
                    failed_sites.append(source)
            except Exception as exc:  # noqa: BLE001
                site_details.append(f"{source}:ERR({type(exc).__name__})")
                failed_sites.append(source)
            time.sleep(0.2)

        if failed_sites:
            add_check(
                checks,
                "news_sites",
                "FAIL",
                f"Lỗi truy cập: {', '.join(failed_sites)} | " + ", ".join(site_details),
                group="local_crawl",
            )
        else:
            add_check(
                checks,
                "news_sites",
                "PASS",
                ", ".join(site_details),
                group="local_crawl",
            )

        # RSS mẫu: feed đầu tiên của mỗi nguồn
        rss_details: list[str] = []
        rss_failed: list[str] = []
        for source in ALL_SOURCES:
            try:
                cfg = get_source_config(source)
                feed = cfg.rss_feeds[0]
                response = client.get(feed.url)
                parsed = feedparser.parse(response.content)
                count = len(parsed.entries)
                rss_details.append(f"{source}:{count}")
                if response.status_code != 200 or count == 0:
                    rss_failed.append(source)
            except Exception as exc:  # noqa: BLE001
                rss_details.append(f"{source}:ERR({type(exc).__name__})")
                rss_failed.append(source)
            time.sleep(0.2)
        total_feeds = sum(len(get_source_config(s).rss_feeds) for s in ALL_SOURCES)
        add_check(
            checks,
            "rss_sample",
            "FAIL" if rss_failed else "PASS",
            f"entries {', '.join(rss_details)} | tổng cấu hình {total_feeds} feed",
            group="local_crawl",
        )

        # Sitemap index của 3 nguồn
        sitemap_details: list[str] = []
        sitemap_failed: list[str] = []
        for source in ALL_SOURCES:
            try:
                cfg = get_source_config(source)
                url = cfg.sitemaps[0]
                response = client.get(url)
                head = response.text[:500].lower()
                ok = response.status_code == 200 and (
                    "<sitemapindex" in head or "<urlset" in head
                )
                sitemap_details.append(f"{source}:{response.status_code}/{len(response.content)//1024}KB")
                if not ok:
                    sitemap_failed.append(source)
            except Exception as exc:  # noqa: BLE001
                sitemap_details.append(f"{source}:ERR({type(exc).__name__})")
                sitemap_failed.append(source)
            time.sleep(0.2)
        add_check(
            checks,
            "sitemaps",
            "FAIL" if sitemap_failed else "PASS",
            (
                ", ".join(sitemap_details)
                + " | VnExpress child sitemap bị chặn sẽ tự fallback category"
            ),
            group="local_crawl",
        )


def check_output_inventory(checks: list[dict[str, Any]], output_dir: Path) -> None:
    article_dirs = []
    if output_dir.exists():
        for item in output_dir.iterdir():
            if (
                item.is_dir()
                and item.name != "categories"
                and (item / "manifest.json").exists()
            ):
                article_dirs.append(item)
    total_size = 0
    for path in output_dir.rglob("*") if output_dir.exists() else []:
        if path.is_file():
            total_size += path.stat().st_size
    add_check(
        checks,
        "local_output",
        "PASS",
        f"{len(article_dirs)} bài đã cào, tổng {total_size / 1024 / 1024:.2f} MB trong {output_dir}",
        group="local_crawl",
    )

    categories_json = output_dir / "categories.json"
    category_lists = list((output_dir / "categories").glob("*/articles.json"))
    if categories_json.exists():
        data = json.loads(categories_json.read_text(encoding="utf-8"))
        sites = data.get("sites") or []
        top = sum(len(s.get("categories") or []) for s in sites)
        urls = sum(s.get("total_urls", 0) or 0 for s in sites)
        add_check(
            checks,
            "category_inventory",
            "PASS",
            f"{len(sites)} site, {top} category cấp 1, {urls} URL; {len(category_lists)} danh sách bài đã quét",
            group="local_crawl",
        )
    else:
        add_check(
            checks,
            "category_inventory",
            "WARN",
            "Chưa có output/categories.json (chạy: python3 crawl_categories.py tree)",
            group="local_crawl",
        )

    flock = shutil.which("flock")
    continuous_script = ROOT / "scripts" / "run_bulk_continuous.py"
    if flock and continuous_script.exists():
        add_check(
            checks,
            "continuous_tooling",
            "PASS",
            f"flock={flock}; {continuous_script.relative_to(ROOT)} sẵn sàng",
            group="local_crawl",
        )
    else:
        add_check(
            checks,
            "continuous_tooling",
            "WARN",
            "Thiếu flock hoặc scripts/run_bulk_continuous.py",
            group="local_crawl",
        )


def tcp_check(host: str, port: int, timeout: float = 2.0) -> tuple[bool, str]:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, "open"
    except Exception as exc:  # noqa: BLE001
        return False, f"{type(exc).__name__}: {exc}"


def check_kafka(checks: list[dict[str, Any]]) -> bool:
    broker = KAFKA_BROKER.split(",")[0].strip()
    parsed = urlparse(f"tcp://{broker}" if "://" not in broker else broker)
    host = parsed.hostname or "kafka"
    port = parsed.port or 9092
    ok, detail = tcp_check(host, port)
    if ok:
        add_check(
            checks,
            "kafka",
            "PASS",
            f"{host}:{port} mở (broker={KAFKA_BROKER}, topic={KAFKA_TOPIC})",
            group="container",
        )
    else:
        add_check(
            checks,
            "kafka",
            "WARN",
            f"Không kết nối được {host}:{port} từ môi trường hiện tại ({detail}). "
            "Chỉ cần cho container lakehouse (rss/replay).",
            group="container",
        )
    return ok


def check_rustfs(checks: list[dict[str, Any]]) -> tuple[bool, str]:
    parsed = urlparse(S3_ENDPOINT)
    host = parsed.hostname or "rustfs"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    ok, detail = tcp_check(host, port)
    if not ok:
        add_check(
            checks,
            "rustfs",
            "WARN",
            f"Không kết nối được {S3_ENDPOINT} từ môi trường hiện tại ({detail}). "
            "Chỉ cần cho backfill/replay của container lakehouse.",
            group="container",
        )
        return False, detail
    bucket_status = "chưa kiểm tra bucket"
    try:
        import boto3
        from botocore.config import Config as BotoConfig

        client = boto3.client(
            "s3",
            endpoint_url=S3_ENDPOINT,
            aws_access_key_id=os.getenv("S3_ACCESS_KEY", "lakehouse_admin"),
            aws_secret_access_key=os.getenv("S3_SECRET_KEY", "lakehouse_secret_2026"),
            region_name=os.getenv("S3_REGION", "us-east-1"),
            config=BotoConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 1},
                connect_timeout=3,
                read_timeout=5,
            ),
        )
        client.head_bucket(Bucket=S3_BUCKET)
        bucket_status = f"bucket {S3_BUCKET} truy cập được"
    except Exception as exc:  # noqa: BLE001
        bucket_status = f"bucket check lỗi: {type(exc).__name__}: {str(exc)[:120]}"
    add_check(
        checks,
        "rustfs",
        "PASS",
        f"{host}:{port} mở; {bucket_status}",
        group="container",
    )
    return True, bucket_status


def check_docker(checks: list[dict[str, Any]]) -> bool:
    docker = shutil.which("docker")
    if not docker:
        add_check(checks, "docker", "WARN", "Chưa cài docker CLI trên máy này", group="container")
        return False
    try:
        result = subprocess.run(
            [docker, "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=12,
            check=False,
        )
    except Exception as exc:  # noqa: BLE001
        add_check(checks, "docker", "WARN", f"Không chạy được docker info: {exc}", group="container")
        return False
    if result.returncode == 0:
        add_check(checks, "docker", "PASS", f"Docker daemon {result.stdout.strip()}", group="container")
        return True
    err = (result.stderr or result.stdout or "").strip().splitlines()
    message = err[0] if err else "unknown"
    add_check(
        checks,
        "docker",
        "WARN",
        f"Không truy cập được Docker daemon: {message}",
        group="container",
    )
    return False


def check_drive(checks: list[dict[str, Any]], args: argparse.Namespace) -> bool:
    info = detect_drive_backend(
        args.backend,
        rclone_remote=args.rclone_remote,
        remote_path=args.remote_path,
        drive_dir=args.drive_dir,
    )
    if info.get("available"):
        add_check(
            checks,
            "drive_backend",
            "PASS",
            f"backend={info['backend']} details={info['details']}",
            group="drive",
        )
        return True
    add_check(
        checks,
        "drive_backend",
        "WARN",
        f"Chưa sẵn sàng upload Drive: {info.get('reason')} | {info.get('hint')}",
        group="drive",
    )
    return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kiểm tra độ sẵn sàng crawl hàng loạt + Drive")
    parser.add_argument("--source", default=DEFAULT_OUTPUT_DIR, help=f"Thư mục output local (mặc định: {DEFAULT_OUTPUT_DIR})")
    parser.add_argument(
        "--out",
        default=str(Path(DEFAULT_OUTPUT_DIR) / "readiness_report.json"),
        help="File JSON báo cáo",
    )
    parser.add_argument("--backend", choices=("auto", "rclone", "folder"), default=os.getenv("DRIVE_BACKEND", "auto"))
    parser.add_argument("--rclone-remote", default=os.getenv("DRIVE_RCLONE_REMOTE", "gdrive"))
    parser.add_argument("--remote-path", default=os.getenv("DRIVE_REMOTE_PATH", "VietnamNewsLakehouse/output"))
    parser.add_argument("--drive-dir", default=os.getenv("DRIVE_DIR", ""))
    parser.add_argument("--require-all", action="store_true", help="Exit 1 nếu chưa sẵn sàng cả container + Drive")
    parser.add_argument("--json", action="store_true", help="In JSON đầy đủ ra stdout")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stderr,
    )

    output_dir = Path(args.source)
    if not output_dir.is_absolute():
        output_dir = ROOT / output_dir

    checks: list[dict[str, Any]] = []
    check_python(checks)
    check_files(checks)
    check_tests(checks)
    check_disk(checks, output_dir)
    check_network(checks)
    check_output_inventory(checks, output_dir)
    docker_ok = check_docker(checks)
    kafka_ok = check_kafka(checks)
    rustfs_ok, _ = check_rustfs(checks)
    drive_ok = check_drive(checks, args)

    # Các điều kiện tổng hợp
    by_name = {c["name"]: c for c in checks}
    local_ready = all(
        by_name.get(name, {}).get("status") == "PASS"
        for name in (
            "python_version",
            "python_modules",
            "repo_files",
            "unit_tests",
            "disk_space",
            "output_writable",
            "news_sites",
            "rss_sample",
            "category_inventory",
            "continuous_tooling",
        )
    )
    container_ready = bool(
        local_ready
        and docker_ok
        and kafka_ok
        and rustfs_ok
        and by_name.get("sitemaps", {}).get("status") == "PASS"
    )
    drive_ready = bool(drive_ok)
    all_ready = local_ready and container_ready and drive_ready

    report = {
        "checked_at": now_iso(),
        "root": str(ROOT),
        "ready": {
            "local_crawl": local_ready,
            "lakehouse_container": container_ready,
            "drive_sync": drive_ready,
            "all": all_ready,
        },
        "checks": checks,
    }
    out_path = Path(args.out)
    if not out_path.is_absolute():
        out_path = ROOT / out_path
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print("\n" + "=" * 72)
        print(f"READINESS REPORT - {report['checked_at']}")
        print("=" * 72)
        for check in checks:
            print(f"[{check['status']:4}] {check['group']:12} {check['name']:22} {check['detail']}")
        print("-" * 72)
        print(f"Crawl local hàng loạt (HTML/JSON + category) : {'READY' if local_ready else 'NOT READY'}")
        print(f"Lakehouse container (Docker/Kafka/RustFS)    : {'READY' if container_ready else 'NOT READY'}")
        print(f"Đồng bộ Google Drive                         : {'READY' if drive_ready else 'NOT READY'}")
        print(f"Báo cáo JSON: {out_path}")
        print("=" * 72)

    if args.require_all:
        return 0 if all_ready else 1
    return 0 if local_ready else 1


if __name__ == "__main__":
    raise SystemExit(main())
