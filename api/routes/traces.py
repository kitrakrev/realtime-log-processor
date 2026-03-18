"""Trace query routes."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from api.main import get_db
from api.models import TraceSpanResponse
from db.models import TraceSpan

router = APIRouter()


@router.get("/traces", response_model=list[TraceSpanResponse])
def get_traces(
    trace_id: str | None = Query(None, description="Filter by trace ID"),
    service: str | None = Query(None, description="Filter by service name"),
    from_time: datetime | None = Query(None, alias="from", description="Start time (inclusive)"),
    to_time: datetime | None = Query(None, alias="to", description="End time (inclusive)"),
    db: Session = Depends(get_db),
) -> list[TraceSpanResponse]:
    """Query distributed trace spans with optional filters."""
    query = db.query(TraceSpan)

    if trace_id is not None:
        query = query.filter(TraceSpan.trace_id == trace_id)
    if service is not None:
        query = query.filter(TraceSpan.service == service)
    if from_time is not None:
        query = query.filter(TraceSpan.start_time >= from_time)
    if to_time is not None:
        query = query.filter(TraceSpan.start_time <= to_time)

    query = query.order_by(TraceSpan.start_time.desc())
    rows = query.all()

    return [
        TraceSpanResponse(
            id=row.id,
            trace_id=row.trace_id,
            span_id=row.span_id,
            parent_span_id=row.parent_span_id,
            service=row.service,
            operation=row.operation,
            start_time=row.start_time,
            end_time=row.end_time,
            duration_ms=row.duration_ms,
            status=row.status,
            attributes=row.attributes,
            created_at=row.created_at,
        )
        for row in rows
    ]
