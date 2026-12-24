"""Test cơ chế backpressure pause/resume của crawler."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from crawler.backpressure import (
    BackpressureConfig,
    BackpressureGate,
    BackpressureMetrics,
    measure_metrics,
)


class BackpressureConfigTest(unittest.TestCase):
    def test_from_env(self) -> None:
        config = BackpressureConfig.from_env(
            {
                "CRAWL_BACKPRESSURE_ENABLED": "0",
                "CRAWL_PAUSE_PENDING_ARTICLES": "500",
                "CRAWL_RESUME_PENDING_ARTICLES": "100",
                "CRAWL_PAUSE_FREE_GB": "4.5",
                "CRAWL_RESUME_FREE_GB": "12",
                "CRAWL_BACKPRESSURE_POLL_SECONDS": "3",
            }
        )
        self.assertFalse(config.enabled)
        self.assertEqual(config.pause_pending_articles, 500)
        self.assertEqual(config.resume_pending_articles, 100)
        self.assertEqual(config.pause_free_gb, 4.5)
        self.assertEqual(config.resume_free_gb, 12.0)
        self.assertEqual(config.poll_seconds, 3.0)

    def test_invalid_and_inverted_thresholds_are_safely_clamped(self) -> None:
        config = BackpressureConfig(
            pause_pending_articles=100,
            resume_pending_articles=200,
            pause_free_gb=10,
            resume_free_gb=5,
            poll_seconds=0.01,
            cache_seconds=99,
        )
        self.assertEqual(config.resume_pending_articles, 99)
        self.assertEqual(config.resume_free_gb, 11.0)
        self.assertEqual(config.cache_seconds, config.poll_seconds)

    def test_should_pause_and_resume_conditions(self) -> None:
        config = BackpressureConfig(
            pause_pending_articles=100,
            resume_pending_articles=20,
            pause_free_gb=10,
            resume_free_gb=20,
        )
        high_backlog = BackpressureMetrics(pending_articles=100, free_gb=50)
        self.assertTrue(config.should_pause(high_backlog)[0])
        self.assertIn("pending", config.should_pause(high_backlog)[1])

        low_disk = BackpressureMetrics(pending_articles=10, free_gb=10)
        self.assertTrue(config.should_pause(low_disk)[0])
        self.assertIn("free", config.should_pause(low_disk)[1])

        safe = BackpressureMetrics(pending_articles=20, free_gb=20)
        self.assertFalse(config.should_pause(safe)[0])
        self.assertTrue(config.can_resume(safe))

        self.assertFalse(
            config.can_resume(BackpressureMetrics(pending_articles=21, free_gb=50))
        )
        self.assertFalse(
            config.can_resume(BackpressureMetrics(pending_articles=20, free_gb=19.9))
        )

        error = BackpressureMetrics(error="Ổ ngoài mất kết nối")
        self.assertTrue(config.should_pause(error)[0])
        self.assertFalse(config.can_resume(error))

    def test_disabled_and_single_guard_configs(self) -> None:
        disabled = BackpressureConfig(enabled=False)
        metrics = BackpressureMetrics(pending_articles=999999, free_gb=0.1)
        self.assertFalse(disabled.should_pause(metrics)[0])
        self.assertTrue(disabled.can_resume(metrics))

        # Chỉ kiểm tra số bài, bỏ qua dung lượng ổ.
        pending_only = BackpressureConfig(
            pause_pending_articles=10,
            resume_pending_articles=2,
            pause_free_gb=0,
        )
        self.assertFalse(
            pending_only.should_pause(
                BackpressureMetrics(pending_articles=5, free_gb=0.0)
            )[0]
        )
        self.assertTrue(
            pending_only.can_resume(
                BackpressureMetrics(pending_articles=2, free_gb=0.0)
            )
        )


class MeasureMetricsTest(unittest.TestCase):
    def test_counts_article_dirs_and_ignores_system_dirs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "1001_bai-mot").mkdir()
            (root / "1002_bai-hai").mkdir()
            (root / "categories").mkdir()
            (root / "logs").mkdir()
            (root / ".hidden").mkdir()
            (root / "_temp").mkdir()
            (root / "note.txt").write_text("x", encoding="utf-8")

            metrics = measure_metrics(root)
            self.assertIsNone(metrics.error)
            self.assertEqual(metrics.pending_articles, 2)
            self.assertIsNotNone(metrics.free_gb)
            assert metrics.free_gb is not None
            self.assertGreater(metrics.free_gb, 0)

    def test_missing_output_reports_error_instead_of_raising(self) -> None:
        metrics = measure_metrics("/tmp/khong-ton-tai-backpressure-test")
        self.assertIsNotNone(metrics.error)
        self.assertIsNone(metrics.pending_articles)


class BackpressureGateTest(unittest.TestCase):
    def test_pauses_then_resumes_and_updates_state_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logs: list[str] = []
            config = BackpressureConfig(
                pause_pending_articles=100,
                resume_pending_articles=10,
                pause_free_gb=0,
                poll_seconds=0.01,
                cache_seconds=0,
            )
            gate = BackpressureGate(root, config, log_fn=logs.append)
            sequence = [
                BackpressureMetrics(pending_articles=100, free_gb=50),
                BackpressureMetrics(pending_articles=50, free_gb=50),
                BackpressureMetrics(pending_articles=10, free_gb=50),
            ]
            with patch(
                "crawler.backpressure.measure_metrics",
                side_effect=sequence,
            ):
                allowed = gate.wait_until_allowed()

            self.assertTrue(allowed)
            self.assertFalse(gate.paused)
            self.assertTrue(any("TẠM DỪNG" in line for line in logs))
            self.assertTrue(any("TIẾP TỤC" in line for line in logs))

            state = json.loads(
                (root / ".backpressure_state.json").read_text(encoding="utf-8")
            )
            self.assertFalse(state["paused"])
            self.assertEqual(state["pending_articles"], 10)
            self.assertIsNone(state["reason"])

    def test_low_disk_pauses_until_both_conditions_safe(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logs: list[str] = []
            config = BackpressureConfig(
                pause_pending_articles=100,
                resume_pending_articles=10,
                pause_free_gb=8,
                resume_free_gb=20,
                poll_seconds=0.01,
                cache_seconds=0,
            )
            gate = BackpressureGate(root, config, log_fn=logs.append)
            sequence = [
                BackpressureMetrics(pending_articles=5, free_gb=8),  # free thấp -> pause
                BackpressureMetrics(pending_articles=5, free_gb=15),  # chưa đủ free -> vẫn pause
                BackpressureMetrics(pending_articles=5, free_gb=25),  # đủ cả hai -> resume
            ]
            with patch(
                "crawler.backpressure.measure_metrics",
                side_effect=sequence,
            ):
                allowed = gate.wait_until_allowed()

            self.assertTrue(allowed)
            self.assertEqual(sum("TẠM DỪNG" in line for line in logs), 1)
            self.assertEqual(sum("TIẾP TỤC" in line for line in logs), 1)

    def test_stop_interrupts_paused_gate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            logs: list[str] = []
            config = BackpressureConfig(
                pause_pending_articles=100,
                resume_pending_articles=10,
                pause_free_gb=0,
                poll_seconds=0.01,
                cache_seconds=0,
            )
            gate = BackpressureGate(root, config, log_fn=logs.append)
            with patch(
                "crawler.backpressure.measure_metrics",
                return_value=BackpressureMetrics(pending_articles=500, free_gb=50),
            ):
                allowed = gate.wait_until_allowed(
                    stop_requested=lambda: any("TẠM DỪNG" in line for line in logs)
                )

            self.assertFalse(allowed)
            self.assertFalse(gate.paused)
            self.assertTrue(any("TẠM DỪNG" in line for line in logs))
            self.assertFalse(any("TIẾP TỤC" in line for line in logs))
            state = json.loads(
                (root / ".backpressure_state.json").read_text(encoding="utf-8")
            )
            self.assertFalse(state["paused"])
            self.assertEqual(state["reason"], "stopped")

    def test_disabled_gate_does_not_measure(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            gate = BackpressureGate(
                Path(tmp),
                BackpressureConfig(enabled=False),
                log_fn=lambda _line: None,
            )
            with patch(
                "crawler.backpressure.measure_metrics",
                side_effect=AssertionError("không được đo khi disabled"),
            ):
                self.assertTrue(gate.wait_until_allowed())
                self.assertFalse(
                    gate.wait_until_allowed(stop_requested=lambda: True)
                )


if __name__ == "__main__":
    unittest.main()
