"""Custom OpenTelemetry exporters for the log pipeline."""

from __future__ import annotations

import json
import logging
import os
from typing import Sequence

from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

logger = logging.getLogger(__name__)

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TRACES_TOPIC = os.getenv("OTEL_KAFKA_TRACES_TOPIC", "traces.spans")


class KafkaSpanExporter(SpanExporter):
    """Export spans to a Kafka topic for downstream processing.

    Uses a synchronous KafkaProducer so it can be plugged into the standard
    OpenTelemetry SDK export pipeline without requiring an event loop.
    """

    def __init__(
        self,
        broker: str = KAFKA_BROKER,
        topic: str = TRACES_TOPIC,
    ) -> None:
        self._broker = broker
        self._topic = topic
        self._producer = None

    def _ensure_producer(self) -> None:
        """Lazily create the Kafka producer on first export."""
        if self._producer is not None:
            return
        try:
            from kafka import KafkaProducer

            self._producer = KafkaProducer(
                bootstrap_servers=self._broker,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
        except Exception:
            logger.exception("Failed to create KafkaProducer for span export")
            raise

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        """Export a batch of spans to Kafka."""
        try:
            self._ensure_producer()
            for span in spans:
                record = {
                    "trace_id": format(span.context.trace_id, "032x"),
                    "span_id": format(span.context.span_id, "016x"),
                    "parent_span_id": (
                        format(span.parent.span_id, "016x") if span.parent else None
                    ),
                    "name": span.name,
                    "start_time": span.start_time,
                    "end_time": span.end_time,
                    "status": span.status.status_code.name,
                    "attributes": dict(span.attributes) if span.attributes else {},
                }
                self._producer.send(self._topic, value=record)  # type: ignore[union-attr]
            self._producer.flush()  # type: ignore[union-attr]
            return SpanExportResult.SUCCESS
        except Exception:
            logger.exception("Failed to export spans to Kafka")
            return SpanExportResult.FAILURE

    def shutdown(self) -> None:
        """Flush and close the underlying Kafka producer."""
        if self._producer is not None:
            self._producer.flush()
            self._producer.close()
            self._producer = None

    def force_flush(self, timeout_millis: int = 30_000) -> bool:
        """Flush pending spans."""
        if self._producer is not None:
            self._producer.flush(timeout=timeout_millis / 1000)
        return True


def get_prometheus_exporter_config() -> dict:
    """Return configuration dict for the Prometheus metric exporter.

    This config is consumed by the OTel Collector or the in-process
    Prometheus exporter depending on deployment mode.
    """
    return {
        "endpoint": os.getenv("PROMETHEUS_ENDPOINT", "0.0.0.0:8889"),
        "namespace": "log_pipeline",
        "const_labels": {
            "environment": os.getenv("ENVIRONMENT", "production"),
        },
        "resource_to_telemetry_conversion": True,
    }
