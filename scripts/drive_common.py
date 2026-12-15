"""Tiện ích dùng chung cho đồng bộ Drive (rclone / thư mục mounted)."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

DEFAULT_RCLONE_REMOTE = os.getenv("DRIVE_RCLONE_REMOTE", "gdrive")
DEFAULT_REMOTE_PATH = os.getenv("DRIVE_REMOTE_PATH", "VietnamNewsLakehouse/output")
DEFAULT_DRIVE_DIR = os.getenv("DRIVE_DIR", "")


def rclone_path() -> str | None:
    return shutil.which("rclone")


def list_rclone_remotes() -> list[str] | None:
    """Trả về danh sách remote hoặc None nếu chưa cài rclone."""
    exe = rclone_path()
    if not exe:
        return None
    try:
        result = subprocess.run(
            [exe, "listremotes"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except Exception:
        return []
    if result.returncode != 0:
        return []
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def detect_drive_backend(
    backend: str = "auto",
    *,
    rclone_remote: str | None = None,
    remote_path: str | None = None,
    drive_dir: str | None = None,
) -> dict[str, Any]:
    """Phát hiện backend upload Drive.

    Trả về dict gồm ``available``, ``backend``, ``details``, ``reason``, ``hint``.
    """
    remote = (rclone_remote or DEFAULT_RCLONE_REMOTE).strip()
    remote_name = remote.split(":", 1)[0]
    remote_path = (remote_path or DEFAULT_REMOTE_PATH).strip().strip("/")
    drive_dir_value = (drive_dir if drive_dir is not None else DEFAULT_DRIVE_DIR).strip()
    drive_dir_path = Path(drive_dir_value).expanduser() if drive_dir_value else None

    remotes = list_rclone_remotes() if backend in {"auto", "rclone"} else None
    rclone_ok = bool(
        remotes is not None
        and any(item.rstrip(":") == remote_name for item in remotes)
    )
    folder_ok = bool(drive_dir_path and drive_dir_path.exists() and drive_dir_path.is_dir())

    hint = (
        "Cài rclone và cấu hình remote Google Drive (vd: `rclone config` tạo remote "
        "tên gdrive), hoặc mount Google Drive Desktop rồi truyền --drive-dir /duong/dan/mount. "
        "Sau đó chạy lại: python3 scripts/sync_to_drive.py --backend auto"
    )

    if backend == "rclone":
        if rclone_ok:
            return {
                "available": True,
                "backend": "rclone",
                "details": {"remote": remote_name, "remote_path": remote_path},
                "reason": None,
                "hint": None,
                "rclone_binary": rclone_path(),
            }
        return {
            "available": False,
            "backend": "rclone",
            "details": {"remote": remote_name, "remote_path": remote_path},
            "reason": (
                "Không tìm thấy rclone"
                if rclone_path() is None
                else f"Remote rclone '{remote_name}:' chưa được cấu hình "
                f"(hiện có: {remotes or []})"
            ),
            "hint": hint,
            "rclone_binary": rclone_path(),
        }

    if backend == "folder":
        if drive_dir_value and drive_dir_path is not None and (
            drive_dir_path.exists() or drive_dir_path.parent.exists()
        ):
            return {
                "available": True,
                "backend": "folder",
                "details": {"drive_dir": str(drive_dir_path), "remote_path": remote_path},
                "reason": None,
                "hint": None,
            }
        return {
            "available": False,
            "backend": "folder",
            "details": {"drive_dir": drive_dir_value, "remote_path": remote_path},
            "reason": (
                "Chưa truyền --drive-dir / DRIVE_DIR"
                if not drive_dir_value
                else f"Thư mục cha của Drive không tồn tại: {drive_dir_value}"
            ),
            "hint": hint,
        }

    # auto
    if rclone_ok:
        return {
            "available": True,
            "backend": "rclone",
            "details": {"remote": remote_name, "remote_path": remote_path},
            "reason": None,
            "hint": None,
            "rclone_binary": rclone_path(),
        }
    if folder_ok:
        return {
            "available": True,
            "backend": "folder",
            "details": {"drive_dir": str(drive_dir_path), "remote_path": remote_path},
            "reason": None,
            "hint": None,
        }
    reasons = []
    if rclone_path() is None:
        reasons.append("chưa cài rclone")
    else:
        reasons.append(f"chưa cấu hình remote '{remote_name}:'")
    if not drive_dir_value:
        reasons.append("chưa có DRIVE_DIR / --drive-dir")
    else:
        reasons.append(f"thư mục Drive không tồn tại: {drive_dir_value}")
    return {
        "available": False,
        "backend": None,
        "details": {"remote": remote_name, "remote_path": remote_path},
        "reason": "; ".join(reasons),
        "hint": hint,
        "rclone_binary": rclone_path(),
    }
