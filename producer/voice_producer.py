"""Voice log Kafka producer for audio-based log messages."""

from __future__ import annotations

import logging
import os
from typing import Any

from aiokafka import AIOKafkaProducer

from producer.schemas import VoiceLogMessage

logger = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
VOICE_TOPIC = "logs.voice.raw"


class VoiceLogProducer:
    """Async Kafka producer for voice log messages."""

    def __init__(self, broker: str = KAFKA_BROKER, topic: str = VOICE_TOPIC) -> None:
        self._broker = broker
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        """Start the Kafka producer."""
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._broker,
            value_serializer=lambda v: v,
        )
        await self._producer.start()
        logger.info("VoiceLogProducer started (broker=%s, topic=%s)", self._broker, self._topic)

    async def stop(self) -> None:
        """Stop the Kafka producer."""
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
            logger.info("VoiceLogProducer stopped")

    async def send(
        self,
        service: str,
        audio_path: str,
        transcription: str | None,
        duration_seconds: float,
        sample_rate: int = 16000,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Send a voice log message to Kafka.

        Args:
            service: Name of the originating service.
            audio_path: Path or URI to the audio file.
            transcription: Transcribed text from the audio, if available.
            duration_seconds: Duration of the audio in seconds.
            sample_rate: Audio sample rate in Hz.
            metadata: Additional key-value metadata.
        """
        if self._producer is None:
            raise RuntimeError("Producer not started. Call start() first.")

        msg = VoiceLogMessage(
            service=service,
            audio_path=audio_path,
            transcription=transcription,
            duration_seconds=duration_seconds,
            sample_rate=sample_rate,
            metadata=metadata or {},
        )
        value = msg.model_dump_json().encode("utf-8")
        await self._producer.send_and_wait(self._topic, value=value)
        logger.debug("Sent voice log: service=%s, audio_path=%s", service, audio_path)

    async def __aenter__(self) -> VoiceLogProducer:
        await self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()
