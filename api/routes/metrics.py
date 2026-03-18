"""Metrics query routes."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from api.main import get_db
from api.models import MetricResponse
from db.models import LogAggregation

router = APIRouter()


@router.get("/metrics", response_model=list[MetricResponse])
def get_metrics(
    window: str | None = Query(None, description="Filter by window size (e.g. '1m', '5m')"),
    service: str | None = Query(None, description="Filter by service name"),
    from_time: datetime | None = Query(None, alias="from", description="Start time (inclusive)"),
    to_time: datetime | None = Query(None, alias="to", description="End time (inclusive)"),
    db: Session = Depends(get_db),
) -> list[MetricResponse]:
    """Query log aggregation metrics with optional filters."""
    query = db.query(LogAggregation)

    if window is not None:
        query = query.filter(LogAggregation.window_size == window)
    if service is not None:
        query = query.filter(LogAggregation.service == service)
    if from_time is not None:
        query = query.filter(LogAggregation.window_start >= from_time)
    if to_time is not None:
        query = query.filter(LogAggregation.window_end <= to_time)

    query = query.order_by(LogAggregation.window_start.desc())
    rows = query.all()

    return [
        MetricResponse(
            id=row.id,
            window_start=row.window_start,
            window_end=row.window_end,
            window_size=row.window_size,
            service=row.service,
            level=row.level,
            count=row.count,
            created_at=row.created_at,
        )
        for row in rows
    ]
