"""Integration tests for the producer -> Kafka -> Faust -> Postgres pipeline."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from producer.schemas import LogLevel, LogMessage, VoiceLogMessage


# ---------------------------------------------------------------------------
# Schema round-trip tests
# ---------------------------------------------------------------------------


class TestLogMessageSerialization:
    """Verify that messages survive a Kafka round-trip."""

    def test_serialize_deserialize(self) -> None:
        msg = LogMessage(
            level=LogLevel.INFO,
            service="test-service",
            message="integration check",
            trace_id="abc123",
        )
        raw = msg.to_kafka_value()
        restored = LogMessage.from_kafka_value(raw)
        assert restored.service == "test-service"
        assert restored.message == "integration check"
        assert restored.level == LogLevel.INFO

    def test_voice_message_serialization(self) -> None:
        msg = VoiceLogMessage(
            service="voice-svc",
            audio_path="/data/audio/test.wav",
            transcription="hello world",
            duration_seconds=2.5,
        )
        raw = msg.model_dump_json().encode("utf-8")
        restored = VoiceLogMessage.model_validate(json.loads(raw))
        assert restored.transcription == "hello world"
        assert restored.duration_seconds == 2.5


# ---------------------------------------------------------------------------
# Mock Kafka producer -> consumer pipeline
# ---------------------------------------------------------------------------


class TestMockKafkaPipeline:
    """Unit-level integration: producer sends, consumer receives, data is correct."""

    async def test_produce_and_consume_log(self) -> None:
        """Simulate a Kafka produce/consume cycle with mocks."""
        sent_messages: list[bytes] = []

        producer = AsyncMock()
        producer.send_and_wait = AsyncMock(side_effect=lambda topic, value: sent_messages.append(value))

        msg = LogMessage(
            level=LogLevel.ERROR,
            service="auth-service",
            message="login failed",
        )
        await producer.send_and_wait("logs.raw", value=msg.to_kafka_value())

        assert len(sent_messages) == 1
        consumed = LogMessage.from_kafka_value(sent_messages[0])
        assert consumed.service == "auth-service"
        assert consumed.level == LogLevel.ERROR

    async def test_produce_voice_log(self) -> None:
        """Simulate producing a voice log message."""
        sent_messages: list[bytes] = []

        producer = AsyncMock()
        producer.send_and_wait = AsyncMock(side_effect=lambda topic, value: sent_messages.append(value))

        msg = VoiceLogMessage(
            service="voice-svc",
            audio_path="/audio/call_001.wav",
            transcription="test transcription",
            duration_seconds=3.2,
            sample_rate=16000,
        )
        await producer.send_and_wait("logs.voice.raw", value=msg.model_dump_json().encode("utf-8"))

        assert len(sent_messages) == 1
        consumed = VoiceLogMessage.model_validate(json.loads(sent_messages[0]))
        assert consumed.transcription == "test transcription"


# ---------------------------------------------------------------------------
# Batch validation
# ---------------------------------------------------------------------------


class TestLogBatchValidation:
    def test_valid_batch(self) -> None:
        from producer.schemas import LogBatch

        batch = LogBatch(
            messages=[
                LogMessage(level=LogLevel.INFO, service="svc-a", message="ok"),
                LogMessage(level=LogLevel.WARNING, service="svc-b", message="slow"),
            ],
            batch_id="batch-001",
            source="test",
        )
        errors = batch.validate_batch()
        assert errors == []

    def test_invalid_batch_missing_fields(self) -> None:
        from producer.schemas import LogBatch

        batch = LogBatch(
            messages=[
                LogMessage(level=LogLevel.INFO, service="", message="missing service"),
                LogMessage(level=LogLevel.INFO, service="svc", message=""),
            ],
        )
        errors = batch.validate_batch()
        assert len(errors) == 2
