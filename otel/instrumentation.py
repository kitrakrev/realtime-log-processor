"""OpenTelemetry SDK instrumentation setup for the log pipeline."""

from __future__ import annotations

import os

from opentelemetry import metrics, trace
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.kafka import KafkaInstrumentor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", "log-pipeline")


def _build_resource() -> Resource:
    """Build an OpenTelemetry resource with service metadata."""
    return Resource.create(
        {
            "service.name": SERVICE_NAME,
            "service.version": "0.1.0",
        }
    )


def init_tracer_provider() -> TracerProvider:
    """Initialize and set the global tracer provider."""
    resource = _build_resource()
    provider = TracerProvider(resource=resource)
    exporter = OTLPSpanExporter(endpoint=OTEL_ENDPOINT, insecure=True)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    return provider


def init_meter_provider() -> MeterProvider:
    """Initialize and set the global meter provider."""
    resource = _build_resource()
    exporter = OTLPMetricExporter(endpoint=OTEL_ENDPOINT, insecure=True)
    reader = PeriodicExportingMetricReader(exporter, export_interval_millis=10_000)
    provider = MeterProvider(resource=resource, metric_readers=[reader])
    metrics.set_meter_provider(provider)
    return provider


def instrument_fastapi(app: object) -> None:
    """Apply OpenTelemetry auto-instrumentation to a FastAPI application.

    Args:
        app: The FastAPI application instance.
    """
    FastAPIInstrumentor.instrument_app(app)  # type: ignore[arg-type]


def instrument_kafka() -> None:
    """Apply OpenTelemetry instrumentation to Kafka producer and consumer."""
    KafkaInstrumentor().instrument()


def setup_otel(fastapi_app: object | None = None) -> None:
    """Convenience helper to initialize all OTel providers and instrumentations.

    Args:
        fastapi_app: Optional FastAPI app to instrument.
    """
    init_tracer_provider()
    init_meter_provider()
    instrument_kafka()
    if fastapi_app is not None:
        instrument_fastapi(fastapi_app)
