"""Log message schemas for the pipeline."""

from __future__ import annotations

import json
from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class LogLevel(str, Enum):
    """Log severity levels."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogMessage(BaseModel):
    """Standard log message schema."""

    timestamp: datetime = Field(default_factory=datetime.utcnow)
    level: LogLevel
    service: str
    message: str
    trace_id: str | None = None
    span_id: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    def to_kafka_value(self) -> bytes:
        """Serialize the log message to bytes for Kafka."""
        return self.model_dump_json().encode("utf-8")

    @classmethod
    def from_kafka_value(cls, data: bytes) -> LogMessage:
        """Deserialize a log message from Kafka bytes."""
        return cls.model_validate(json.loads(data.decode("utf-8")))


class LogBatch(BaseModel):
    """A batch of log messages."""
    messages: list[LogMessage]
    batch_id: str = ""
    source: str = ""

    def validate_batch(self) -> list[str]:
        """Validate all messages and return list of errors."""
        errors = []
        for i, msg in enumerate(self.messages):
            if not msg.service:
                errors.append(f"Message {i}: missing service")
            if not msg.message:
                errors.append(f"Message {i}: missing message")
        return errors


class VoiceLogMessage(BaseModel):
    """Voice log message schema for audio-based logs."""

    timestamp: datetime = Field(default_factory=datetime.utcnow)
    service: str
    audio_path: str
    transcription: str | None = None
    duration_seconds: float
    sample_rate: int = 16000
    metadata: dict[str, Any] = Field(default_factory=dict)
