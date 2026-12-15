#!/usr/bin/env python3
"""Đồng bộ output lên Google Drive liên tục theo chu kỳ.

Mỗi chu kỳ gọi ``scripts/sync_to_drive.py``:
- bố cục output hiện có vào drive_export/
- upload incremental lên Drive bằng rclone (backend auto)

Chạy nền:
  nohup python3 scripts/run_drive_sync_loop.py --interval 300 \
    --rclone-remote gdrive --remote-path VietnamNewsLakehouse/output \
    > /dev/null 2>&1 &
"""

from __future__ import annotations

import argparse
import fcntl
import logging
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from crawler.paths import (  # noqa: E402
    DEFAULT_OUTPUT_DIR,
    DEFAULT_STAGING_DIR,
)

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")
logger = logging.getLogger("drive_sync_loop")
STOP_REQUESTED = False


def now_iso() -> str:
    return datetime.now(VN_TZ).isoformat(timespec="seconds")


def handle_signal(signum: int, _frame: object) -> None:
    global STOP_REQUESTED
    STOP_REQUESTED = True
    logger.warning("Nhận signal %s — sẽ dừng sau chu kỳ hiện tại", signum)


def append_log(log_file: Path, text: str) -> None:
    log_file.parent.mkdir(parents=True, exist_ok=True)
    with log_file.open("a", encoding="utf-8") as handle:
        handle.write(text)


def run_sync(args: argparse.Namespace, log_file: Path) -> int:
    cmd = [
        sys.executable,
        str(ROOT / "scripts" / "sync_to_drive.py"),
        "--source",
        str(Path(args.out).resolve()),
        "--staging",
        str(Path(args.staging).resolve()),
        "--backend",
        args.backend,
        "--rclone-remote",
        args.rclone_remote,
        "--remote-path",
        args.remote_path,
    ]
    if args.drive_dir:
        cmd.extend(["--drive-dir", args.drive_dir])
    if args.lakehouse_dir:
        cmd.extend(["--lakehouse-dir", args.lakehouse_dir])
    if args.checksums:
        cmd.append("--checksums")
    if args.dry_run:
        cmd.append("--dry-run")

    header = f"\n[{now_iso()}] >>> SYNC START: {' '.join(cmd)}\n"
    print(header, end="", flush=True)
    append_log(log_file, header)
    started = time.monotonic()
    result = subprocess.run(
        cmd,
        cwd=str(ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    output = result.stdout or ""
    if output:
        print(output, end="", flush=True)
        append_log(log_file, output if output.endswith("\n") else output + "\n")
    elapsed = time.monotonic() - started
    footer = f"[{now_iso()}] <<< SYNC END rc={result.returncode} thời_gian={elapsed:.1f}s\n"
    print(footer, end="", flush=True)
    append_log(log_file, footer)
    return result.returncode


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Đồng bộ output lên Google Drive liên tục theo chu kỳ."
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.getenv("DRIVE_SYNC_INTERVAL", "300")),
        help="Chu kỳ đồng bộ (giây), mặc định 300",
    )
    parser.add_argument("--out", default=DEFAULT_OUTPUT_DIR, help="Thư mục output crawl")
    parser.add_argument("--staging", default=DEFAULT_STAGING_DIR, help="Thư mục staging")
    parser.add_argument("--backend", choices=("auto", "rclone", "folder"), default=os.getenv("DRIVE_BACKEND", "auto"))
    parser.add_argument("--rclone-remote", default=os.getenv("DRIVE_RCLONE_REMOTE", "gdrive"))
    parser.add_argument("--remote-path", default=os.getenv("DRIVE_REMOTE_PATH", "VietnamNewsLakehouse/output"))
    parser.add_argument("--drive-dir", default=os.getenv("DRIVE_DIR", ""))
    parser.add_argument("--lakehouse-dir", default=os.getenv("LAKEHOUSE_WORKSPACE", "/workspace"))
    parser.add_argument("--checksums", action="store_true", help="Tạo checksums.sha256 mỗi chu kỳ")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--once", action="store_true", help="Chạy 1 chu kỳ rồi thoát")
    parser.add_argument(
        "--stop-file",
        default=str(Path(DEFAULT_OUTPUT_DIR) / ".stop_drive_sync"),
        help="File cờ dừng vòng sync (mặc định <out>/.stop_drive_sync)",
    )
    parser.add_argument(
        "--lock-file",
        default=str(Path(DEFAULT_STAGING_DIR) / ".drive_sync_loop.lock"),
    )
    parser.add_argument(
        "--log-file",
        default=str(Path(DEFAULT_OUTPUT_DIR) / "logs" / "drive_sync.log"),
    )
    parser.add_argument("--log-level", default="INFO")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    staging = Path(args.staging)
    staging.mkdir(parents=True, exist_ok=True)
    lock_path = Path(args.lock_file)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_handle = lock_path.open("w", encoding="utf-8")
    try:
        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        logger.error("Đã có vòng sync khác chạy (lock %s)", lock_path)
        lock_handle.close()
        return 1
    lock_handle.write(str(os.getpid()))
    lock_handle.flush()

    log_file = Path(args.log_file)
    stop_file = Path(args.stop_file)
    logger.info(
        "Bắt đầu Drive sync loop: interval=%ss | out=%s | staging=%s | remote=%s:%s | stop=%s",
        args.interval,
        args.out,
        args.staging,
        args.rclone_remote,
        args.remote_path,
        stop_file,
    )
    exit_code = 0
    try:
        while not STOP_REQUESTED and not stop_file.exists():
            rc = run_sync(args, log_file)
            if rc != 0:
                exit_code = rc
                logger.warning("Chu kỳ sync trả mã %d", rc)
            if args.once:
                break
            slept = 0
            while (
                slept < args.interval
                and not STOP_REQUESTED
                and not stop_file.exists()
            ):
                time.sleep(min(2, max(0, args.interval - slept)))
                slept += 2
    finally:
        try:
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
        finally:
            lock_handle.close()
        logger.info("Dừng Drive sync loop")
    return 0 if exit_code in (0, 2) else exit_code


if __name__ == "__main__":
    raise SystemExit(main())
