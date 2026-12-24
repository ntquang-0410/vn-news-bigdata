#!/usr/bin/env python3
"""Chạy crawl hàng loạt liên tục theo các category đã phát hiện.

Mỗi vòng sẽ lần lượt gọi ``crawl_categories.py crawl`` cho từng category
(articles + comments + images), có lock chống chạy trùng, state file để resume,
và tuỳ chọn đồng bộ Drive sau mỗi category.

Ví dụ:
  python3 scripts/run_bulk_continuous.py --once --max-pages 2 --limit-articles 20
  python3 scripts/run_bulk_continuous.py --cycle-sleep 1800 --sync-drive
  nohup python3 scripts/run_bulk_continuous.py --sync-drive > /dev/null 2>&1 &
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from crawler.backpressure import BackpressureGate  # noqa: E402
from crawler.paths import (  # noqa: E402
    DEFAULT_CATEGORIES_FILE,
    DEFAULT_OUTPUT_DIR,
    DEFAULT_STAGING_DIR,
)

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")
logger = logging.getLogger("bulk_continuous")
STOP_REQUESTED = False
CURRENT_CHILD: subprocess.Popen[str] | None = None


def now_iso() -> str:
    return datetime.now(VN_TZ).isoformat(timespec="seconds")


def handle_signal(signum: int, _frame: Any) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True
    logger.warning("Nhận signal %s, sẽ dừng sau bước hiện tại...", signum)
    child = CURRENT_CHILD
    if child is not None and child.poll() is None:
        try:
            child.terminate()
        except Exception:  # noqa: BLE001
            pass


def load_categories(
    categories_file: Path,
    *,
    source_filter: set[str] | None = None,
    name_filter: str | None = None,
    max_categories: int = 0,
) -> list[dict[str, str]]:
    items: list[dict[str, str]] = []
    seen: set[str] = set()

    def add(source: str, name: str, url: str) -> None:
        if not url or not url.startswith(("http://", "https://")):
            return
        clean = url.rstrip("/")
        if clean in seen:
            return
        seen.add(clean)
        items.append({"source": source, "name": name, "url": url})

    if categories_file.exists():
        data = json.loads(categories_file.read_text(encoding="utf-8"))
        sites = data.get("sites") if isinstance(data, dict) else data
        if isinstance(sites, list):
            for site in sites:
                source = str(site.get("site") or "unknown")
                home_host = urlparse(site.get("home") or "").netloc.lower().removeprefix("www.")
                for cat in site.get("categories") or []:
                    children = cat.get("children") or []
                    add(source, cat.get("name", ""), cat.get("url", ""))
                    for child in children:
                        child_url = child.get("url", "")
                        # Bỏ link ngoài domain của báo (vd: video.vnexpress.net, esportsfan.net)
                        child_host = urlparse(child_url).netloc.lower().removeprefix("www.")
                        if home_host and child_host != home_host:
                            continue
                        add(source, child.get("name", ""), child_url)
    if not items:
        try:
            from crawler.config import SOURCE_CONFIGS

            for source, cfg in SOURCE_CONFIGS.items():
                for name, url in cfg.category_pages:
                    add(source, name, url)
        except Exception as exc:  # noqa: BLE001
            logger.error("Không load được category từ config: %s", exc)

    if source_filter:
        items = [item for item in items if item["source"] in source_filter]
    if name_filter:
        needle = name_filter.casefold()
        items = [
            item
            for item in items
            if needle in item["name"].casefold() or needle in item["url"].casefold()
        ]
    if max_categories and max_categories > 0:
        items = items[:max_categories]
    return items


def append_log_line(log_file: Path, line: str) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as handle:
        handle.write(line)
        if not line.endswith("\n"):
            handle.write("\n")


def run_category(
    category: dict[str, str],
    args: argparse.Namespace,
    log_file: Path,
    stop_file: Path,
) -> dict[str, Any]:
    global CURRENT_CHILD
    output_dir = Path(args.out).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    cmd = [
        sys.executable,
        str(ROOT / "crawl_categories.py"),
        "--delay",
        str(args.delay),
        "--timeout",
        str(args.timeout),
        "crawl",
        category["url"],
        "--out",
        str(output_dir),
        "--skip-existing",
        "--stop-file",
        str(stop_file),
        "--workers",
        str(args.workers),
        "--rps",
        str(args.rps),
        "--retries",
        str(args.retries),
    ]
    if args.max_pages <= 0:
        cmd.append("--all")
    else:
        cmd.extend(["--max-pages", str(args.max_pages)])
    if args.limit_articles and args.limit_articles > 0:
        cmd.extend(["--limit-articles", str(args.limit_articles)])
    if args.no_comments:
        cmd.append("--no-comments")
    if args.download_images:
        cmd.append("--download-images")

    header = (
        f"\n[{now_iso()}] >>> START {category['source']} | {category['name']} | {category['url']}\n"
        f"[{now_iso()}] CMD: {' '.join(cmd)}\n"
    )
    print(header, end="", flush=True)
    append_log_line(log_file, header)

    started = time.monotonic()
    returncode = 1
    try:
        CURRENT_CHILD = subprocess.Popen(
            cmd,
            cwd=str(ROOT),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        child = CURRENT_CHILD

        def monitor_stop() -> None:
            """Theo dõi stop file/signal liên tục, kể cả khi category đang chạy lâu."""
            global STOP_REQUESTED
            while child.poll() is None:
                if STOP_REQUESTED or stop_file.exists():
                    STOP_REQUESTED = True
                    try:
                        child.terminate()
                    except Exception:  # noqa: BLE001
                        pass
                    try:
                        child.wait(timeout=5)
                    except Exception:  # noqa: BLE001
                        try:
                            child.kill()
                        except Exception:  # noqa: BLE001
                            pass
                    break
                time.sleep(0.5)

        monitor = threading.Thread(target=monitor_stop, daemon=True)
        monitor.start()
        assert child.stdout is not None
        for line in child.stdout:
            print(line, end="", flush=True)
            append_log_line(log_file, line)
        returncode = child.wait()
        monitor.join(timeout=2)
        if STOP_REQUESTED or stop_file.exists():
            stop_msg = f"[{now_iso()}] Đã dừng category theo stop file / tín hiệu dừng\n"
            print(stop_msg, end="", flush=True)
            append_log_line(log_file, stop_msg)
    except Exception as exc:  # noqa: BLE001
        message = f"[{now_iso()}] LỖI chạy category {category['url']}: {exc}\n"
        print(message, end="", flush=True)
        append_log_line(log_file, message)
    finally:
        CURRENT_CHILD = None

    elapsed = time.monotonic() - started
    footer = (
        f"[{now_iso()}] <<< END rc={returncode} thời_gian={elapsed:.1f}s "
        f"{category['name']} ({category['url']})\n"
    )
    print(footer, end="", flush=True)
    append_log_line(log_file, footer)
    return {
        "source": category["source"],
        "name": category["name"],
        "url": category["url"],
        "returncode": returncode,
        "elapsed_seconds": round(elapsed, 2),
        "finished_at": now_iso(),
    }


def sync_drive(args: argparse.Namespace, log_file: Path) -> None:
    cmd = [
        sys.executable,
        str(ROOT / "scripts" / "sync_to_drive.py"),
        "--source",
        str(Path(args.out).resolve()),
        "--staging",
        str(Path(args.staging).resolve()),
        "--backend",
        args.drive_backend,
        "--rclone-remote",
        args.rclone_remote,
        "--remote-path",
        args.remote_path,
    ]
    if args.drive_dir:
        cmd.extend(["--drive-dir", args.drive_dir])
    if args.lakehouse_dir:
        cmd.extend(["--lakehouse-dir", args.lakehouse_dir])
    if args.drive_checksums:
        cmd.append("--checksums")
    if args.drive_dry_run:
        cmd.append("--dry-run")

    message = f"[{now_iso()}] Đồng bộ Drive: {' '.join(cmd)}\n"
    print(message, end="", flush=True)
    append_log_line(log_file, message)
    result = subprocess.run(cmd, cwd=str(ROOT), check=False)
    if result.returncode != 0:
        warning = (
            f"[{now_iso()}] CẢNH BÁO: sync Drive trả mã {result.returncode} "
            "(chưa cấu hình hoặc lỗi upload)\n"
        )
        print(warning, end="", flush=True)
        append_log_line(log_file, warning)


def write_state(state_file: Path, state: dict[str, Any]) -> None:
    state_file.parent.mkdir(parents=True, exist_ok=True)
    temp = state_file.with_suffix(".tmp")
    temp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(state_file)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Crawl hàng loạt liên tục theo category (có lock + state + sync Drive)."
    )
    parser.add_argument(
        "--categories-file",
        default=DEFAULT_CATEGORIES_FILE,
        help=f"File cây category (mặc định {DEFAULT_CATEGORIES_FILE})",
    )
    parser.add_argument("--sources", default="", help="Lọc nguồn, vd: vnexpress,dantri")
    parser.add_argument("--category-name", default="", help="Lọc theo tên/URL category")
    parser.add_argument("--max-categories", type=int, default=0)
    parser.add_argument("--cycle-sleep", type=int, default=1800, help="Nghỉ giữa 2 vòng (giây)")
    parser.add_argument("--max-pages", type=int, default=20, help="Số trang mỗi category (0 = all)")
    parser.add_argument("--limit-articles", type=int, default=0, help="Giới hạn bài mỗi category (0 = all)")
    parser.add_argument("--out", default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--staging", default=DEFAULT_STAGING_DIR)
    parser.add_argument("--lakehouse-dir", default=os.getenv("LAKEHOUSE_WORKSPACE", "/workspace"))
    parser.add_argument("--delay", type=float, default=1.0, help="Delay tuần tự khi --rps = 0")
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument(
        "--workers",
        type=int,
        default=int(os.getenv("CRAWL_WORKERS", "4")),
        help="Số luồng crawl bài đồng thời (mặc định 4)",
    )
    parser.add_argument(
        "--rps",
        type=float,
        default=float(os.getenv("CRAWL_RPS", "1.0")),
        help="Giới hạn request/giây mỗi domain (mặc định 1.0)",
    )
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--no-comments", action="store_true")
    parser.add_argument("--download-images", action="store_true")
    parser.add_argument("--sync-drive", action="store_true", help="Gọi sync_to_drive.py sau mỗi category")
    parser.add_argument("--drive-backend", choices=("auto", "rclone", "folder"), default=os.getenv("DRIVE_BACKEND", "auto"))
    parser.add_argument("--rclone-remote", default=os.getenv("DRIVE_RCLONE_REMOTE", "gdrive"))
    parser.add_argument("--remote-path", default=os.getenv("DRIVE_REMOTE_PATH", "VietnamNewsLakehouse/output"))
    parser.add_argument("--drive-dir", default=os.getenv("DRIVE_DIR", ""))
    parser.add_argument("--drive-checksums", action="store_true")
    parser.add_argument("--drive-dry-run", action="store_true")
    parser.add_argument("--once", action="store_true", help="Chạy 1 vòng rồi thoát")
    parser.add_argument("--dry-run", action="store_true", help="Chỉ in danh sách/category, không chạy crawl")
    parser.add_argument("--lock-file", default=str(Path(DEFAULT_OUTPUT_DIR) / ".bulk_continuous.lock"))
    parser.add_argument("--stop-file", default=str(Path(DEFAULT_OUTPUT_DIR) / ".stop_bulk"))
    parser.add_argument("--log-file", default=str(Path(DEFAULT_OUTPUT_DIR) / "logs" / "bulk_continuous.log"))
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    categories_path = Path(args.categories_file)
    if not categories_path.is_absolute():
        categories_path = ROOT / categories_path
    source_filter = {s.strip() for s in args.sources.split(",") if s.strip()} or None
    categories = load_categories(
        categories_path,
        source_filter=source_filter,
        name_filter=args.category_name or None,
        max_categories=args.max_categories,
    )
    if not categories:
        logger.error("Không có category nào để chạy (kiểm tra %s)", categories_path)
        return 1

    if args.dry_run:
        print(f"Sẽ chạy {len(categories)} category (mỗi category tối đa {args.max_pages} trang):")
        for idx, cat in enumerate(categories, start=1):
            print(f"{idx:3}. [{cat['source']:9}] {cat['name'][:40]:40} {cat['url']}")
        return 0

    output_dir = Path(args.out).resolve()
    lock_path = Path(args.lock_file)
    if not lock_path.is_absolute():
        lock_path = ROOT / lock_path
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_handle = lock_path.open("w", encoding="utf-8")
    try:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.error("Đã có tiến trình bulk continuous khác đang chạy (lock: %s)", lock_path)
        lock_handle.close()
        return 1
    lock_handle.write(str(os.getpid()))
    lock_handle.flush()

    log_file = Path(args.log_file)
    if not log_file.is_absolute():
        log_file = ROOT / log_file
    state_file = output_dir / "bulk_continuous_state.json"
    stop_file = Path(args.stop_file)
    if not stop_file.is_absolute():
        stop_file = ROOT / stop_file

    def log_backpressure(line: str) -> None:
        print(line, flush=True)
        append_log_line(log_file, line)

    backpressure = BackpressureGate(output_dir, log_fn=log_backpressure)
    logger.info("Backpressure config: %s", backpressure.config.as_dict())

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    logger.info(
        "Bắt đầu bulk continuous: %d category, max_pages=%s, cycle_sleep=%ss, sync_drive=%s",
        len(categories),
        "all" if args.max_pages <= 0 else args.max_pages,
        args.cycle_sleep,
        args.sync_drive,
    )
    logger.info("Lock: %s | log: %s | stop file: %s", lock_path, log_file, stop_file)
    if stop_file.exists():
        logger.warning(
            "Stop file %s đang tồn tại — crawler sẽ không chạy. "
            "Xoá file này trước khi muốn chạy lại: rm -f %s",
            stop_file,
            stop_file,
        )

    state: dict[str, Any] = {
        "started_at": now_iso(),
        "pid": os.getpid(),
        "categories_total": len(categories),
        "cycle": 0,
        "completed_categories": 0,
        "failed_categories": 0,
        "last_category": None,
        "last_result": None,
    }
    write_state(state_file, state)

    exit_code = 0
    try:
        while not STOP_REQUESTED and not stop_file.exists():
            state["cycle"] += 1
            cycle = state["cycle"]
            logger.info("===== BẮT ĐẦU VÒNG %d (%d category) =====", cycle, len(categories))
            for idx, category in enumerate(categories, start=1):
                if STOP_REQUESTED or stop_file.exists():
                    break
                if not backpressure.wait_until_allowed(
                    stop_file=stop_file,
                    stop_requested=lambda: STOP_REQUESTED,
                ):
                    break
                logger.info(
                    "[vòng %d - %d/%d] %s | %s",
                    cycle,
                    idx,
                    len(categories),
                    category["source"],
                    category["url"],
                )
                state["last_category"] = category
                write_state(state_file, state)
                result = run_category(category, args, log_file, stop_file)
                state["last_result"] = result
                if result["returncode"] == 0:
                    state["completed_categories"] += 1
                else:
                    state["failed_categories"] += 1
                    exit_code = 1
                state["updated_at"] = now_iso()
                write_state(state_file, state)

                if args.sync_drive and not STOP_REQUESTED and not stop_file.exists():
                    sync_drive(args, log_file)
                if STOP_REQUESTED or stop_file.exists():
                    logger.info("Đã nhận yêu cầu dừng (stop file / signal) — dừng vòng lặp.")
                    break

            if args.once:
                break
            if STOP_REQUESTED or stop_file.exists():
                break
            logger.info("Hết vòng %d, nghỉ %ss...", cycle, args.cycle_sleep)
            slept = 0
            while (
                slept < args.cycle_sleep
                and not STOP_REQUESTED
                and not stop_file.exists()
            ):
                time.sleep(min(5, args.cycle_sleep - slept))
                slept += 5
    finally:
        state["stopped_at"] = now_iso()
        write_state(state_file, state)
        try:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
        finally:
            lock_handle.close()
        logger.info(
            "Dừng bulk continuous: vòng=%s, thành công=%s, lỗi=%s",
            state["cycle"],
            state["completed_categories"],
            state["failed_categories"],
        )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
