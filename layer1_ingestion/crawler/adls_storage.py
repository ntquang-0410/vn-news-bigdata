"""Storage adapter cho Layer 1/2.

- Ưu tiên Azure ADLS Gen2 (``azure-storage-file-datalake``) cho Bronze backfill.
- Hỗ trợ ``local`` mirror để chạy/test không cần Azure.
- Giữ adapter ``s3`` (RustFS/MinIO boto3) cho tương thích code cũ.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path
from typing import Any

from .config import (
    ADLS_ACCOUNT_KEY,
    ADLS_ACCOUNT_NAME,
    ADLS_BACKFILL_PREFIX,
    ADLS_CONNECTION_STRING,
    ADLS_FILESYSTEM,
    ADLS_LOCAL_ROOT,
    S3_BACKFILL_PREFIX,
    STORAGE_BACKEND,
)

logger = logging.getLogger("crawler.storage")


class LocalLakeStorage:
    def __init__(self, root: str | Path = ADLS_LOCAL_ROOT) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def upload_file(self, local_path: str | Path, key: str) -> str:
        target = self.root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(local_path), str(target))
        return str(target)

    def download_file(self, key: str, local_path: str | Path) -> Path:
        target = Path(local_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(self.root / key), str(target))
        return target

    def list_keys(self, prefix: str) -> list[str]:
        base = self.root / prefix
        if base.is_file():
            return [prefix]
        if not base.exists():
            return []
        return sorted(
            str(path.relative_to(self.root))
            for path in base.rglob("*")
            if path.is_file()
        )

    def describe(self) -> str:
        return f"local:{self.root}"


class ADLSStorage:
    """Upload/download Parquet qua Azure Data Lake Storage Gen2."""

    def __init__(
        self,
        *,
        account_name: str = ADLS_ACCOUNT_NAME,
        account_key: str = ADLS_ACCOUNT_KEY,
        connection_string: str = ADLS_CONNECTION_STRING,
        filesystem: str = ADLS_FILESYSTEM,
    ) -> None:
        try:
            from azure.storage.filedatalake import DataLakeServiceClient
        except ImportError as exc:  # pragma: no cover - optional dependency
            raise RuntimeError(
                "Thiếu thư viện azure-storage-file-datalake. "
                "Cài: pip install azure-storage-file-datalake"
            ) from exc

        if connection_string:
            self.client = DataLakeServiceClient.from_connection_string(connection_string)
        elif account_name and account_key:
            self.client = DataLakeServiceClient(
                account_url=f"https://{account_name}.dfs.core.windows.net",
                credential=account_key,
            )
        else:
            raise RuntimeError(
                "Chưa cấu hình ADLS Gen2: cần ADLS_CONNECTION_STRING hoặc "
                "ADLS_ACCOUNT_NAME + ADLS_ACCOUNT_KEY"
            )
        self.filesystem = filesystem
        self.account_name = getattr(self.client, "account_name", account_name) or account_name
        self.fs_client = self.client.get_file_system_client(self.filesystem)

    def _ensure_dirs(self, key: str) -> None:
        parts = [p for p in key.strip("/").split("/")[:-1] if p]
        current = ""
        for part in parts:
            current = f"{current}/{part}" if current else part
            try:
                self.fs_client.get_directory_client(current).create_directory()
            except Exception:  # noqa: BLE001 - directory có thể đã tồn tại
                pass

    def upload_file(self, local_path: str | Path, key: str) -> str:
        key = key.lstrip("/")
        self._ensure_dirs(key)
        file_client = self.fs_client.get_file_client(key)
        with open(local_path, "rb") as handle:
            file_client.upload_data(handle, overwrite=True)
        return f"abfss://{self.filesystem}@{self.account_name}.dfs.core.windows.net/{key}"

    def download_file(self, key: str, local_path: str | Path) -> Path:
        target = Path(local_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        file_client = self.fs_client.get_file_client(key.lstrip("/"))
        data = file_client.download_file()
        target.write_bytes(data.readall())
        return target

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        try:
            paths = self.fs_client.get_paths(path=prefix.strip("/"), recursive=True)
            for item in paths:
                if getattr(item, "is_directory", False):
                    continue
                name = getattr(item, "name", "")
                if name:
                    keys.append(name)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Không list được ADLS prefix %s: %s", prefix, exc)
        return sorted(keys)

    def describe(self) -> str:
        return f"adls:{self.filesystem}@{self.account_name}"


class LegacyS3StorageAdapter:
    """Tương thích ngược với S3-compatible RustFS/MinIO (boto3)."""

    def __init__(self) -> None:
        from .storage import S3Storage

        self.impl = S3Storage()
        self.impl.ensure_bucket()

    def upload_file(self, local_path: str | Path, key: str) -> str:
        return self.impl.upload_file(local_path, key)

    def download_file(self, key: str, local_path: str | Path) -> Path:
        return self.impl.download_file(key, local_path)

    def list_keys(self, prefix: str) -> list[str]:
        return self.impl.list_keys(prefix)

    def describe(self) -> str:
        return f"s3:{self.impl.bucket}@{self.impl.endpoint}"


def create_lake_storage(backend: str | None = None) -> Any:
    """Tạo storage theo ``STORAGE_BACKEND``: auto|adls|local|s3."""
    choice = (backend or STORAGE_BACKEND or "auto").strip().lower()
    if choice == "s3":
        return LegacyS3StorageAdapter()
    if choice == "local":
        return LocalLakeStorage()
    if choice == "adls":
        return ADLSStorage()
    # auto
    if ADLS_CONNECTION_STRING or (ADLS_ACCOUNT_NAME and ADLS_ACCOUNT_KEY):
        try:
            return ADLSStorage()
        except Exception as exc:  # noqa: BLE001
            logger.warning("Không khởi tạo được ADLS (%s), fallback local mirror", exc)
    else:
        logger.warning(
            "Chưa cấu hình ADLS Gen2 -> dùng local mirror %s "
            "(đặt STORAGE_BACKEND=adls và ADLS_* để upload Azure)",
            ADLS_LOCAL_ROOT,
        )
    return LocalLakeStorage()


def backfill_prefix_for(storage: Any) -> str:
    if isinstance(storage, LocalLakeStorage) or isinstance(storage, ADLSStorage):
        return ADLS_BACKFILL_PREFIX
    return S3_BACKFILL_PREFIX
