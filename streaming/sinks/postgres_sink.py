"""PostgreSQL sink agent — batches processed logs and writes them to PostgreSQL."""

import json
import logging
import os
from datetime import datetime, timezone

from streaming.faust_app import app, processed_logs_topic

logger = logging.getLogger(__name__)

PG_SINK_BATCH_SIZE = int(os.getenv("PG_SINK_BATCH_SIZE", "50"))

_batch: list[dict] = []


def _flush_batch(batch: list[dict]) -> None:
    """Write a batch of log dicts to PostgreSQL using SQLAlchemy."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from db.models import Log

    database_url = os.getenv(
        "DATABASE_URL", "postgresql://localhost:5432/logpipeline"
    )
    engine = create_engine(database_url)

    with Session(engine) as session:
        for entry in batch:
            row = Log(
                timestamp=datetime.fromisoformat(
                    entry.get("timestamp", datetime.now(timezone.utc).isoformat())
                ),
                level=entry.get("level", "INFO"),
                service=entry.get("service", "unknown"),
                message=entry.get("message", ""),
                trace_id=entry.get("trace_id"),
                span_id=entry.get("span_id"),
                metadata=entry.get("metadata", {}),
                processed_at=datetime.fromisoformat(
                    entry.get("processed_at", datetime.now(timezone.utc).isoformat())
                ),
            )
            session.add(row)
        session.commit()
        logger.info("Flushed %d logs to PostgreSQL", len(batch))


@app.agent(processed_logs_topic)
async def postgres_sink(stream):
    """Consume processed logs and batch-write them to PostgreSQL."""
    global _batch
    async for event in stream:
        try:
            log_data = json.loads(event)
            _batch.append(log_data)

            if len(_batch) >= PG_SINK_BATCH_SIZE:
                _flush_batch(_batch)
                _batch = []
        except Exception:
            logger.exception("postgres_sink: failed to process event")
