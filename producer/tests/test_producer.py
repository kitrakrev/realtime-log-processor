"""Tests for log producer and schemas."""

from __future__ import annotations

from datetime import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from producer.log_producer import LogProducer
from producer.schemas import LogBatch, LogLevel, LogMessage, VoiceLogMessage


class TestLogMessage:
    """Tests for LogMessage schema."""

    def test_create_log_message(self) -> None:
        log = LogMessage(
            level=LogLevel.INFO,
            service="test-service",
            message="Test message",
        )
        assert log.level == LogLevel.INFO
        assert log.service == "test-service"
        assert log.message == "Test message"
        assert isinstance(log.timestamp, datetime)

    def test_all_fields(self) -> None:
        ts = datetime(2026, 1, 10, 12, 0, 0)
        log = LogMessage(
            timestamp=ts,
            level=LogLevel.ERROR,
            service="auth-service",
            message="Auth failed",
            trace_id="trace-123",
            span_id="span-456",
            metadata={"user_id": "u1"},
        )
        assert log.timestamp == ts
        assert log.level == LogLevel.ERROR
        assert log.service == "auth-service"
        assert log.message == "Auth failed"
        assert log.trace_id == "trace-123"
        assert log.span_id == "span-456"
        assert log.metadata == {"user_id": "u1"}

    def test_to_from_kafka_value(self) -> None:
        log = LogMessage(
            level=LogLevel.WARNING,
            service="api-service",
            message="High latency detected",
            trace_id="trace-abc",
        )
        data = log.to_kafka_value()
        assert isinstance(data, bytes)

        restored = LogMessage.from_kafka_value(data)
        assert restored.level == log.level
        assert restored.service == log.service
        assert restored.message == log.message
        assert restored.trace_id == log.trace_id

    def test_invalid_level(self) -> None:
        with pytest.raises(ValueError):
            LogMessage(
                level="INVALID",  # type: ignore[arg-type]
                service="test",
                message="test",
            )


class TestVoiceLogMessage:
    """Tests for VoiceLogMessage schema."""

    def test_create_voice_log(self) -> None:
        voice_log = VoiceLogMessage(
            service="voice-service",
            audio_path="/data/audio/call_001.wav",
            transcription="Hello, how can I help?",
            duration_seconds=3.5,
            sample_rate=16000,
        )
        assert voice_log.service == "voice-service"
        assert voice_log.audio_path == "/data/audio/call_001.wav"
        assert voice_log.transcription == "Hello, how can I help?"
        assert voice_log.duration_seconds == 3.5
        assert voice_log.sample_rate == 16000
        assert isinstance(voice_log.timestamp, datetime)


class TestLogBatch:
    def test_create_batch(self):
        msgs = [LogMessage(level=LogLevel.INFO, service="svc", message=f"msg-{i}") for i in range(10)]
        batch = LogBatch(messages=msgs, batch_id="batch-001", source="test")
        assert len(batch.messages) == 10

    def test_validate_batch_valid(self):
        msgs = [LogMessage(level=LogLevel.INFO, service="svc", message="hello")]
        batch = LogBatch(messages=msgs)
        errors = batch.validate_batch()
        assert len(errors) == 0

    def test_validate_batch_missing_fields(self):
        msgs = [LogMessage(level=LogLevel.INFO, service="", message="hello")]
        batch = LogBatch(messages=msgs)
        errors = batch.validate_batch()
        assert len(errors) == 1
        assert "missing service" in errors[0]


class TestLogProducer:
    """Tests for LogProducer."""

    @pytest.mark.asyncio
    async def test_send_without_start_raises(self) -> None:
        producer = LogProducer()
        log = LogMessage(level=LogLevel.INFO, service="test", message="test")
        with pytest.raises(RuntimeError, match="not started"):
            await producer.send_log(log)

    @pytest.mark.asyncio
    async def test_batch_without_start_raises(self) -> None:
        producer = LogProducer()
        log = LogMessage(level=LogLevel.INFO, service="test", message="test")
        with pytest.raises(RuntimeError, match="not started"):
            await producer.send_batch([log])

    @pytest.mark.asyncio
    async def test_start_stop(self) -> None:
        with patch("producer.log_producer.AIOKafkaProducer") as mock_cls:
            mock_instance = AsyncMock()
            mock_cls.return_value = mock_instance

            producer = LogProducer(bootstrap_servers="localhost:9092")
            await producer.start()
            assert producer._started is True
            mock_instance.start.assert_awaited_once()

            await producer.stop()
            assert producer._started is False
            mock_instance.stop.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_send_log_with_mock(self) -> None:
        with patch("producer.log_producer.AIOKafkaProducer") as mock_cls:
            mock_instance = AsyncMock()
            mock_cls.return_value = mock_instance

            producer = LogProducer()
            await producer.start()

            log = LogMessage(level=LogLevel.INFO, service="test", message="hello")
            await producer.send_log(log)

            mock_instance.send_and_wait.assert_awaited_once()
            call_args = mock_instance.send_and_wait.call_args
            assert call_args[0][0] == "logs.raw"
            assert isinstance(call_args[0][1], bytes)

            await producer.stop()
