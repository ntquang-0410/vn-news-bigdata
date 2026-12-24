"""Đọc file .env đơn giản (không cần thư viện ngoài).

Không ghi đè biến môi trường đã có sẵn, nên env của Docker/shell luôn được ưu tiên.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def load_dotenv(path: str | Path | None = None) -> Path | None:
    candidates: list[Path]
    if path is not None:
        candidates = [Path(path).expanduser()]
    else:
        repo_root = Path(__file__).resolve().parent.parent
        candidates = [Path.cwd() / ".env", repo_root / ".env"]

    for candidate in candidates:
        if not candidate.is_file():
            continue
        try:
            lines = candidate.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        for raw in lines:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[len("export ") :].strip()
            if "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            if not _KEY_RE.match(key):
                continue
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
                value = value[1:-1]
            if key not in os.environ:
                os.environ[key] = value
        return candidate
    return None
