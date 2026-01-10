"""Async Kafka log producer."""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import datetime

from aiokafka import AIOKafkaProducer

from producer.schemas import LogLevel, LogMessage, VoiceLogMessage

logger = logging.getLogger(__name__)

TOPIC_LOGS_RAW = "logs.raw"
TOPIC_VOICE_RAW = "logs.voice.raw"


class LogProducer:
    """Async Kafka producer for log messages."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        batch_size: int = 16384,
        linger_ms: int = 10,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.batch_size = batch_size
        self.linger_ms = linger_ms
        self._producer: AIOKafkaProducer | None = None
        self._started = False

    async def start(self) -> None:
        """Start the Kafka producer."""
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            batch_size=self.batch_size,
            linger_ms=self.linger_ms,
        )
        await self._producer.start()
        self._started = True
        logger.info("LogProducer started, bootstrap_servers=%s", self.bootstrap_servers)

    async def stop(self) -> None:
        """Stop the Kafka producer."""
        if self._producer is not None:
            await self._producer.stop()
            self._started = False
            logger.info("LogProducer stopped")

    async def send_log(self, log: LogMessage, topic: str = TOPIC_LOGS_RAW) -> None:
        """Send a single log message to Kafka."""
        if not self._started or self._producer is None:
            raise RuntimeError("Producer is not started. Call start() first.")
        await self._producer.send_and_wait(topic, log.to_kafka_value())
        logger.debug("Sent log to %s: %s", topic, log.message)

    async def send_batch(
        self, logs: list[LogMessage], topic: str = TOPIC_LOGS_RAW
    ) -> None:
        """Send a batch of log messages to Kafka."""
        if not self._started or self._producer is None:
            raise RuntimeError("Producer is not started. Call start() first.")
        for log in logs:
            await self._producer.send(topic, log.to_kafka_value())
        await self._producer.flush()
        logger.info("Sent batch of %d logs to %s", len(logs), topic)


async def produce_sample_logs(
    producer: LogProducer, count: int = 10, service: str = "sample-service"
) -> list[LogMessage]:
    """Generate and send sample log messages for testing."""
    levels = list(LogLevel)
    messages = [
        "Request received",
        "Processing started",
        "Database query executed",
        "Cache miss",
        "Response sent",
        "Connection timeout",
        "Authentication failed",
        "Task completed",
        "Memory threshold exceeded",
        "Service health check passed",
    ]
    logs: list[LogMessage] = []
    for i in range(count):
        log = LogMessage(
            timestamp=datetime.utcnow(),
            level=levels[i % len(levels)],
            service=service,
            message=messages[i % len(messages)],
            trace_id=str(uuid.uuid4()),
            span_id=str(uuid.uuid4())[:16],
            metadata={"index": i},
        )
        logs.append(log)
    await producer.send_batch(logs)
    return logs
