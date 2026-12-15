"""Tầng HTTP: retry, headers giống trình duyệt, rate-limit theo domain, thread-safe."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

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
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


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
    """HTTP client dùng chung cho đa luồng.

    - Mỗi thread có ``requests.Session`` riêng (thread-local).
    - ``rate_limit`` (request/giây/domain) dùng khi crawl đa luồng để không
      vượt giới hạn của từng site; ``delay`` giữ hành vi tuần tự cũ.
    - Gặp 429/5xx sẽ retry với exponential backoff + Retry-After, đồng thời
      tạm cooldown domain đó cho tất cả thread.
    """

    def __init__(
        self,
        *,
        timeout: float = 30.0,
        retries: int = 3,
        delay: float = 0.8,
        rate_limit: float = 0.0,
        proxy: str | None = None,
    ) -> None:
        self.timeout = timeout
        self.retries = max(0, int(retries))
        self.delay = delay
        self.rate_limit = max(0.0, float(rate_limit or 0.0))
        self.min_interval = 1.0 / self.rate_limit if self.rate_limit > 0 else 0.0
        self.proxy = proxy

        self._local = threading.local()
        self._states: dict[str, dict[str, Any]] = {}
        self._states_lock = threading.Lock()
        self._global_lock = threading.Lock()
        self._last_request = 0.0

    # ------------------------------------------------------------------
    # Session / throttling
    # ------------------------------------------------------------------

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        session.headers.update(DEFAULT_HEADERS)
        if self.proxy:
            session.proxies.update({"http": self.proxy, "https": self.proxy})
        retry = Retry(
            total=self.retries,
            connect=self.retries,
            read=self.retries,
            # Status 429/5xx do vòng lặp bên dưới xử lý để có cooldown domain
            status=0,
            backoff_factor=0.6,
            allowed_methods=frozenset({"GET", "HEAD"}),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=16, pool_maxsize=16)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session

    @property
    def session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = self._build_session()
            self._local.session = session
        return session

    def _domain_state(self, url: str) -> dict[str, Any]:
        domain = urlparse(url).netloc.lower()
        with self._states_lock:
            state = self._states.get(domain)
            if state is None:
                state = {"lock": threading.Lock(), "next": 0.0}
                self._states[domain] = state
            return state

    def _throttle(self, url: str) -> None:
        if self.rate_limit > 0:
            state = self._domain_state(url)
            with state["lock"]:
                now = time.monotonic()
                wait = state["next"] - now
                if wait > 0:
                    time.sleep(wait)
                state["next"] = time.monotonic() + self.min_interval
            return
        # Chế độ tuần tự cũ: delay toàn cục
        if self.delay <= 0:
            return
        with self._global_lock:
            elapsed = time.monotonic() - self._last_request
            if elapsed < self.delay:
                time.sleep(self.delay - elapsed)
            self._last_request = time.monotonic()

    def _cooldown_domain(self, url: str, seconds: float) -> None:
        if self.rate_limit <= 0:
            return
        state = self._domain_state(url)
        with state["lock"]:
            state["next"] = max(state["next"], time.monotonic() + max(0.0, seconds))

    # ------------------------------------------------------------------
    # GET
    # ------------------------------------------------------------------

    def get(
        self,
        url: str,
        *,
        encoding: str | None = None,
        referer: str | None = None,
        extra_headers: dict[str, str] | None = None,
        allow_status: tuple[int, ...] = (200,),
    ) -> FetchResult:
        headers: dict[str, str] = {}
        if referer:
            headers["Referer"] = referer
        if extra_headers:
            headers.update(extra_headers)

        attempts = self.retries + 1
        last_error: Exception | None = None
        for attempt in range(attempts):
            self._throttle(url)
            started = time.monotonic()
            try:
                resp = self.session.get(
                    url,
                    timeout=self.timeout,
                    headers=headers or None,
                    allow_redirects=True,
                )
            except requests.RequestException as exc:
                last_error = exc
                if attempt < attempts - 1:
                    time.sleep(min(2 ** (attempt + 1), 8))
                    continue
                raise FetchError(f"GET {url} thất bại: {exc}") from exc

            status = resp.status_code
            if status in RETRYABLE_STATUS:
                retry_after = resp.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    wait = min(int(retry_after), 30)
                else:
                    wait = min(2 ** (attempt + 1), 16)
                self._cooldown_domain(url, wait)
                last_error = FetchError(
                    f"GET {url} trả về HTTP {status} (mong đợi {allow_status})"
                )
                if attempt < attempts - 1:
                    time.sleep(wait)
                    continue
                raise last_error

            elapsed_ms = int((time.monotonic() - started) * 1000)
            if status not in allow_status:
                raise FetchError(
                    f"GET {url} trả về HTTP {status} "
                    f"(mong đợi {allow_status})"
                )

            if encoding:
                resp.encoding = encoding
            elif not resp.encoding or resp.encoding.lower() in {"iso-8859-1", "ascii"}:
                resp.encoding = "utf-8"

            return FetchResult(
                url=url,
                final_url=resp.url,
                status_code=status,
                headers={k: v for k, v in resp.headers.items()},
                content=resp.content,
                text=resp.text,
                elapsed_ms=elapsed_ms,
            )

        raise FetchError(f"GET {url} thất bại: {last_error}")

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
