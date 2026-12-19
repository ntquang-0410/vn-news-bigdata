"""Backpressure: tạm dừng crawler khi ổ tạm/backlog upload quá cao.

Crawler và vòng sync Drive chạy độc lập. Nếu crawler cào nhanh hơn tốc độ
upload/prune thì số bài chờ trong ``output/`` tăng dần. Module này cung cấp
một gate nhẹ, thread-safe:

- Trước mỗi bài/category, crawler gọi ``wait_until_allowed()``.
- Nếu số bài chờ >= ngưỡng cao hoặc dung lượng trống <= ngưỡng thấp:
  crawler tạm dừng, in log và ghi trạng thái ra ``.backpressure_state.json``.
- Vòng sync Drive tiếp tục upload + prune. Khi số bài chờ <= ngưỡng thấp
  **và** dung lượng trống >= ngưỡng cao, crawler tự chạy tiếp.
- Stop file / tín hiệu dừng vẫn được kiểm tra liên tục khi đang tạm dừng.
"""

from __future__ import annotations

import json
import os
import shutil
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

VN_TZ = timezone(timedelta(hours=7), name="Asia/Ho_Chi_Minh")
SPECIAL_OUTPUT_DIRS = {"categories", "logs"}
DEFAULT_BACKPRESSURE_STATE_FILE = ".backpressure_state.json"


def _now_iso() -> str:
    return datetime.now(VN_TZ).isoformat(timespec="seconds")


def _env_bool(
    name: str,
    env: Mapping[str, str],
    default: bool,
) -> bool:
    raw = str(env.get(name, "")).strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return default


def _env_int(name: str, env: Mapping[str, str], default: int) -> int:
    raw = str(env.get(name, "")).strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def _env_float(name: str, env: Mapping[str, str], default: float) -> float:
    raw = str(env.get(name, "")).strip()
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


@dataclass(frozen=True)
class BackpressureConfig:
    """Cấu hình ngưỡng pause/resume.

    - ``pause_pending_articles`` / ``resume_pending_articles``: ngưỡng theo số
      thư mục bài viết đang nằm trong output chờ upload/prune.
    - ``pause_free_gb`` / ``resume_free_gb``: ngưỡng theo dung lượng trống của
      Filesystem chứa output (ổ ngoài).
    - Giá trị <= 0 cho cặp ngưỡng nào thì tắt kiểm tra theo tiêu chí đó.
    """

    enabled: bool = True
    pause_pending_articles: int = 10000
    resume_pending_articles: int = 1000
    pause_free_gb: float = 8.0
    resume_free_gb: float = 20.0
    poll_seconds: float = 15.0
    cache_seconds: float = 5.0

    def __post_init__(self) -> None:
        object.__setattr__(self, "enabled", bool(self.enabled))

        pause_pending = max(0, int(self.pause_pending_articles))
        resume_pending = max(0, int(self.resume_pending_articles))
        if pause_pending > 0 and resume_pending >= pause_pending:
            resume_pending = max(0, pause_pending - 1)
        object.__setattr__(self, "pause_pending_articles", pause_pending)
        object.__setattr__(self, "resume_pending_articles", resume_pending)

        pause_free = max(0.0, float(self.pause_free_gb))
        resume_free = max(0.0, float(self.resume_free_gb))
        if pause_free > 0 and resume_free <= pause_free:
            resume_free = round(pause_free + 1.0, 2)
        object.__setattr__(self, "pause_free_gb", pause_free)
        object.__setattr__(self, "resume_free_gb", resume_free)

        poll = max(0.01, float(self.poll_seconds))
        cache = max(0.0, float(self.cache_seconds))
        object.__setattr__(self, "poll_seconds", poll)
        object.__setattr__(self, "cache_seconds", min(cache, poll))

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
    ) -> "BackpressureConfig":
        values = os.environ if env is None else env
        return cls(
            enabled=_env_bool("CRAWL_BACKPRESSURE_ENABLED", values, True),
            pause_pending_articles=_env_int(
                "CRAWL_PAUSE_PENDING_ARTICLES", values, 10000
            ),
            resume_pending_articles=_env_int(
                "CRAWL_RESUME_PENDING_ARTICLES", values, 1000
            ),
            pause_free_gb=_env_float("CRAWL_PAUSE_FREE_GB", values, 8.0),
            resume_free_gb=_env_float("CRAWL_RESUME_FREE_GB", values, 20.0),
            poll_seconds=_env_float("CRAWL_BACKPRESSURE_POLL_SECONDS", values, 15.0),
            cache_seconds=_env_float("CRAWL_BACKPRESSURE_CACHE_SECONDS", values, 5.0),
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "pause_pending_articles": self.pause_pending_articles,
            "resume_pending_articles": self.resume_pending_articles,
            "pause_free_gb": self.pause_free_gb,
            "resume_free_gb": self.resume_free_gb,
            "poll_seconds": self.poll_seconds,
            "cache_seconds": self.cache_seconds,
        }

    def should_pause(self, metrics: "BackpressureMetrics") -> tuple[bool, str | None]:
        if not self.enabled:
            return False, None
        if metrics.error:
            return True, metrics.error

        reasons: list[str] = []
        pending = metrics.pending_articles
        free_gb = metrics.free_gb
        if (
            self.pause_pending_articles > 0
            and pending is not None
            and pending >= self.pause_pending_articles
        ):
            reasons.append(
                f"pending={pending} bài >= {self.pause_pending_articles} bài"
            )
        if (
            self.pause_free_gb > 0
            and free_gb is not None
            and free_gb <= self.pause_free_gb
        ):
            reasons.append(
                f"free={free_gb:.2f}GB <= {self.pause_free_gb:.2f}GB"
            )
        if reasons:
            return True, "; ".join(reasons)
        return False, None

    def can_resume(self, metrics: "BackpressureMetrics") -> bool:
        if not self.enabled:
            return True
        if metrics.error:
            return False
        if self.pause_pending_articles > 0:
            if (
                metrics.pending_articles is None
                or metrics.pending_articles > self.resume_pending_articles
            ):
                return False
        if self.pause_free_gb > 0:
            if (
                metrics.free_gb is None
                or metrics.free_gb < self.resume_free_gb
            ):
                return False
        return True

    def resume_description(self) -> str:
        parts: list[str] = []
        if self.pause_pending_articles > 0:
            parts.append(
                f"pending <= {self.resume_pending_articles} bài"
            )
        if self.pause_free_gb > 0:
            parts.append(
                f"free >= {self.resume_free_gb:.2f}GB"
            )
        return " và ".join(parts) if parts else "điều kiện đã đạt"


@dataclass(frozen=True)
class BackpressureMetrics:
    pending_articles: int | None = None
    free_gb: float | None = None
    error: str | None = None


def measure_metrics(output_dir: str | Path) -> BackpressureMetrics:
    """Đo số bài đang chờ trong output và dung lượng trống của ổ chứa output."""
    root = Path(output_dir)
    try:
        usage = shutil.disk_usage(root)
    except OSError as exc:
        return BackpressureMetrics(
            error=f"không đọc được dung lượng ổ tại {root}: {exc}"
        )

    free_gb = usage.free / (1024 ** 3)
    pending = 0
    try:
        with os.scandir(root) as entries:
            for entry in entries:
                name = entry.name
                if name in SPECIAL_OUTPUT_DIRS or name.startswith((".", "_")):
                    continue
                try:
                    if entry.is_dir(follow_symlinks=False):
                        pending += 1
                except OSError:
                    continue
    except OSError as exc:
        return BackpressureMetrics(
            free_gb=free_gb,
            error=f"không đọc được thư mục output {root}: {exc}",
        )

    return BackpressureMetrics(pending_articles=pending, free_gb=free_gb)


class BackpressureGate:
    """Gate dùng chung cho các worker và vòng điều phối category."""

    def __init__(
        self,
        output_dir: str | Path,
        config: BackpressureConfig | None = None,
        *,
        log_fn: Callable[[str], None] | None = None,
        state_file: str | Path | None = None,
    ) -> None:
        self.output_dir = Path(output_dir)
        self.config = config or BackpressureConfig.from_env()
        self.state_file = (
            Path(state_file)
            if state_file is not None
            else self.output_dir / DEFAULT_BACKPRESSURE_STATE_FILE
        )
        self._log_fn = log_fn or (lambda line: print(line, flush=True))
        self._lock = threading.Lock()
        self._measure_lock = threading.Lock()
        self._metrics_cache: BackpressureMetrics | None = None
        self._metrics_cached_at = 0.0
        self._paused = False
        self._last_state_write = 0.0
        self._state_initialized = False

    @property
    def paused(self) -> bool:
        with self._lock:
            return self._paused

    @staticmethod
    def _is_stopped(
        stop_file: Path | None,
        stop_requested: Callable[[], bool] | None,
    ) -> bool:
        if stop_requested is not None:
            try:
                if stop_requested():
                    return True
            except Exception:  # noqa: BLE001
                pass
        if stop_file is not None:
            try:
                if Path(stop_file).exists():
                    return True
            except OSError:
                pass
        return False

    def _get_metrics(self) -> BackpressureMetrics:
        now = time.monotonic()
        with self._measure_lock:
            if (
                self._metrics_cache is not None
                and now - self._metrics_cached_at <= self.config.cache_seconds
            ):
                return self._metrics_cache
            metrics = measure_metrics(self.output_dir)
            self._metrics_cache = metrics
            self._metrics_cached_at = time.monotonic()
            return metrics

    def _write_state_unlocked(
        self,
        *,
        paused: bool,
        reason: str | None,
        metrics: BackpressureMetrics,
    ) -> None:
        payload = {
            "paused": paused,
            "reason": reason,
            "pending_articles": metrics.pending_articles,
            "free_gb": round(metrics.free_gb, 2)
            if metrics.free_gb is not None
            else None,
            "error": metrics.error,
            "thresholds": self.config.as_dict(),
            "pid": os.getpid(),
            "updated_at": _now_iso(),
        }
        self._last_state_write = time.monotonic()
        self._state_initialized = True
        try:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            temp = self.state_file.with_name(
                f"{self.state_file.name}.tmp.{os.getpid()}.{threading.get_ident()}"
            )
            temp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            temp.replace(self.state_file)
        except OSError:
            # Ổ tạm read-only/mất kết nối: không làm sập crawler vì lỗi ghi state.
            pass

    def _log_unlocked(self, message: str) -> None:
        line = f"[{_now_iso()}] [BACKPRESSURE] {message}"
        try:
            self._log_fn(line)
        except Exception:  # noqa: BLE001
            pass

    @staticmethod
    def _metrics_text(metrics: BackpressureMetrics) -> str:
        pending = (
            f"{metrics.pending_articles} bài"
            if metrics.pending_articles is not None
            else "không rõ"
        )
        free = (
            f"{metrics.free_gb:.2f}GB"
            if metrics.free_gb is not None
            else "không rõ"
        )
        return f"pending={pending}, free={free}"

    def wait_until_allowed(
        self,
        *,
        stop_file: str | Path | None = None,
        stop_requested: Callable[[], bool] | None = None,
    ) -> bool:
        """Chờ đến khi được phép crawl tiếp.

        Trả về ``True`` nếu được phép chạy tiếp, ``False`` nếu gặp yêu cầu dừng.
        """
        stop_path = Path(stop_file) if stop_file is not None else None
        if not self.config.enabled:
            return not self._is_stopped(stop_path, stop_requested)

        while True:
            if self._is_stopped(stop_path, stop_requested):
                with self._lock:
                    was_paused = self._paused
                    if was_paused:
                        self._paused = False
                        metrics = (
                            self._metrics_cache
                            if self._metrics_cache is not None
                            else BackpressureMetrics()
                        )
                        self._write_state_unlocked(
                            paused=False, reason="stopped", metrics=metrics
                        )
                return False

            metrics = self._get_metrics()
            now = time.monotonic()

            with self._lock:
                if not self._paused:
                    should_pause, reason = self.config.should_pause(metrics)
                    if not should_pause:
                        if not self._state_initialized:
                            self._write_state_unlocked(
                                paused=False, reason=None, metrics=metrics
                            )
                        return True
                    self._paused = True
                    self._write_state_unlocked(
                        paused=True, reason=reason, metrics=metrics
                    )
                    self._log_unlocked(
                        "TẠM DỪNG crawler: "
                        f"{reason} ({self._metrics_text(metrics)}). "
                        "Chờ Drive upload/prune giải phóng backlog; "
                        f"sẽ chạy tiếp khi {self.config.resume_description()}."
                    )
                else:
                    if self.config.can_resume(metrics):
                        self._paused = False
                        self._write_state_unlocked(
                            paused=False, reason=None, metrics=metrics
                        )
                        self._log_unlocked(
                            "TIẾP TỤC crawler: điều kiện an toàn đã đạt "
                            f"({self._metrics_text(metrics)})."
                        )
                        return True
                    if now - self._last_state_write >= self.config.poll_seconds:
                        _, current_reason = self.config.should_pause(metrics)
                        self._write_state_unlocked(
                            paused=True,
                            reason=current_reason,
                            metrics=metrics,
                        )

            # Ngủ từng lát ngắn để phản hồi stop file/signal kịp thời.
            deadline = time.monotonic() + self.config.poll_seconds
            while time.monotonic() < deadline:
                if self._is_stopped(stop_path, stop_requested):
                    break
                time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
