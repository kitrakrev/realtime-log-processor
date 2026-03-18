"""Log query routes."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, Query
from sqlalchemy.orm import Session

from api.main import get_db
from api.models import LogResponse
from db.models import Log

router = APIRouter()


@router.get("/logs", response_model=list[LogResponse])
def get_logs(
    level: str | None = Query(None, description="Filter by log level"),
    service: str | None = Query(None, description="Filter by service name"),
    from_time: datetime | None = Query(None, alias="from", description="Start time (inclusive)"),
    to_time: datetime | None = Query(None, alias="to", description="End time (inclusive)"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum results to return"),
    offset: int = Query(0, ge=0, description="Number of results to skip"),
    db: Session = Depends(get_db),
) -> list[LogResponse]:
    """Query stored log entries with optional filters."""
    query = db.query(Log)

    if level is not None:
        query = query.filter(Log.level == level.upper())
    if service is not None:
        query = query.filter(Log.service == service)
    if from_time is not None:
        query = query.filter(Log.timestamp >= from_time)
    if to_time is not None:
        query = query.filter(Log.timestamp <= to_time)

    query = query.order_by(Log.timestamp.desc())
    rows = query.offset(offset).limit(limit).all()

    return [
        LogResponse(
            id=row.id,
            timestamp=row.timestamp,
            level=row.level,
            service=row.service,
            message=row.message,
            trace_id=row.trace_id,
            span_id=row.span_id,
            metadata=row.metadata,
            processed_at=row.processed_at,
        )
        for row in rows
    ]
