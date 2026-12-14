"""Tầng HTTP: retry, headers giống trình duyệt, lưu thông tin phản hồi."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .utils import sha256_bytes, utc_now_iso

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,image/apng,*/*;q=0.8"
    ),
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Upgrade-Insecure-Requests": "1",
}


class FetchError(RuntimeError):
    """Không tải được tài nguyên."""


@dataclass
class FetchResult:
    url: str
    final_url: str
    status_code: int
    headers: dict[str, str]
    content: bytes
    text: str
    elapsed_ms: int
    fetched_at: str = field(default_factory=utc_now_iso)
    sha256: str = ""

    def __post_init__(self) -> None:
        if not self.sha256:
            self.sha256 = sha256_bytes(self.content)

    def as_dict(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "final_url": self.final_url,
            "status_code": self.status_code,
            "headers": self.headers,
            "elapsed_ms": self.elapsed_ms,
            "fetched_at": self.fetched_at,
            "bytes": len(self.content),
            "sha256": self.sha256,
        }


class Fetcher:
    def __init__(
        self,
        *,
        timeout: float = 30.0,
        retries: int = 3,
        delay: float = 0.8,
        proxy: str | None = None,
    ) -> None:
        self.timeout = timeout
        self.delay = delay
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        if proxy:
            self.session.proxies.update({"http": proxy, "https": proxy})

        retry = Retry(
            total=retries,
            connect=retries,
            read=retries,
            status=retries,
            backoff_factor=0.6,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET", "HEAD"}),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self._last_request = 0.0

    def _polite_wait(self) -> None:
        if self.delay <= 0:
            return
        elapsed = time.monotonic() - self._last_request
        if elapsed < self.delay:
            time.sleep(self.delay - elapsed)
        self._last_request = time.monotonic()

    def get(
        self,
        url: str,
        *,
        encoding: str | None = None,
        referer: str | None = None,
        extra_headers: dict[str, str] | None = None,
        allow_status: tuple[int, ...] = (200,),
    ) -> FetchResult:
        self._polite_wait()
        headers: dict[str, str] = {}
        if referer:
            headers["Referer"] = referer
        if extra_headers:
            headers.update(extra_headers)
        started = time.monotonic()
        try:
            resp = self.session.get(
                url,
                timeout=self.timeout,
                headers=headers or None,
                allow_redirects=True,
            )
        except requests.RequestException as exc:
            raise FetchError(f"GET {url} thất bại: {exc}") from exc

        elapsed_ms = int((time.monotonic() - started) * 1000)
        if resp.status_code not in allow_status:
            raise FetchError(
                f"GET {url} trả về HTTP {resp.status_code} "
                f"(mong đợi {allow_status})"
            )

        if encoding:
            resp.encoding = encoding
        elif not resp.encoding or resp.encoding.lower() in {"iso-8859-1", "ascii"}:
            resp.encoding = "utf-8"

        return FetchResult(
            url=url,
            final_url=resp.url,
            status_code=resp.status_code,
            headers={k: v for k, v in resp.headers.items()},
            content=resp.content,
            text=resp.text,
            elapsed_ms=elapsed_ms,
        )

    def get_json(self, url: str, *, referer: str | None = None) -> dict[str, Any]:
        result = self.get(url, referer=referer)
        try:
            import json

            return json.loads(result.text)
        except ValueError as exc:
            raise FetchError(f"GET {url} không trả về JSON hợp lệ: {exc}") from exc

    def download(self, url: str, *, referer: str | None = None) -> FetchResult:
        return self.get(
            url,
            referer=referer,
            extra_headers={"Accept": "image/png,image/jpeg,image/*;q=0.8"},
        )
