"""Tests for the enrich_log pure function.

These tests do NOT import faust or require Kafka — they only exercise
the pure Python enrichment logic.
"""
import sys
from unittest.mock import MagicMock

# Prevent importing faust (which may not be installed) by mocking it
# before importing the module under test.
sys.modules.setdefault("faust", MagicMock())

from streaming.agents.log_agent import enrich_log  # noqa: E402


class TestEnrichLog:
    def test_adds_processed_at(self):
        result = enrich_log({"message": "hello"})
        assert "processed_at" in result
        # ISO-8601 format check
        assert "T" in result["processed_at"]

    def test_normalizes_level(self):
        result = enrich_log({"level": "warn", "message": "disk full"})
        assert result["level"] == "WARNING"

        result = enrich_log({"level": "err", "message": "crash"})
        assert result["level"] == "ERROR"

        result = enrich_log({"level": "CRIT", "message": "meltdown"})
        assert result["level"] == "CRITICAL"

    def test_normalizes_service(self):
        result = enrich_log({"service": "  My Service ", "message": "ok"})
        assert result["service"] == "my-service"

    def test_default_level(self):
        result = enrich_log({"message": "no level given"})
        assert result["level"] == "INFO"

    def test_preserves_original_fields(self):
        original = {
            "message": "test event",
            "timestamp": "2026-01-18T09:00:00Z",
            "host": "node-1",
            "level": "debug",
        }
        result = enrich_log(original)
        assert result["message"] == "test event"
        assert result["timestamp"] == "2026-01-18T09:00:00Z"
        assert result["host"] == "node-1"
        assert result["pipeline_version"] == "0.1.0"
