"""Pydantic models for the FastAPI query layer."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class LogResponse(BaseModel):
    """API representation of a stored log entry."""

    id: int
    timestamp: datetime
    level: str
    service: str
    message: str
    trace_id: str | None = None
    span_id: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    processed_at: datetime


class LogQuery(BaseModel):
    """Query parameters for filtering logs."""

    level: str | None = None
    service: str | None = None
    from_time: datetime | None = Field(None, alias="from")
    to_time: datetime | None = Field(None, alias="to")
    limit: int = Field(100, ge=1, le=1000)
    offset: int = Field(0, ge=0)


class MetricResponse(BaseModel):
    """API representation of a log aggregation metric."""

    id: int
    window_start: datetime
    window_end: datetime
    window_size: str
    service: str
    level: str
    count: int
    created_at: datetime


class TraceSpanResponse(BaseModel):
    """API representation of a distributed trace span."""

    id: int
    trace_id: str
    span_id: str
    parent_span_id: str | None = None
    service: str
    operation: str
    start_time: datetime
    end_time: datetime | None = None
    duration_ms: float | None = None
    status: str
    attributes: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


class HealthResponse(BaseModel):
    """Health check response."""

    status: str
    database: str


class ErrorResponse(BaseModel):
    """Standard error response."""

    detail: str
