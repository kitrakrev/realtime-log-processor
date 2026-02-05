"""Windowed aggregation agent — counts log events per service/level in tumbling windows."""

import json
import logging
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from streaming.faust_app import app, processed_logs_topic, aggregated_topic

logger = logging.getLogger(__name__)

WINDOW_SIZES_MINUTES = [1, 5, 60]
EMIT_EVERY_N = int(os.getenv("AGG_EMIT_EVERY_N", "100"))

# In-memory counters: {window_key: count}
_counters: dict[str, int] = defaultdict(int)
_messages_since_emit = 0


def _window_key(timestamp_str: str, window_minutes: int, service: str, level: str) -> str:
    """Compute a deterministic key for the tumbling window that *timestamp* falls into.

    The window start is the largest multiple of *window_minutes* that is <= the
    given timestamp (floored to the minute boundary).

    Returns a string of the form ``"<window_start_iso>|<window_end_iso>|<window_size>|<service>|<level>"``.
    """
    ts = datetime.fromisoformat(timestamp_str)
    # floor to the window boundary
    total_minutes = ts.hour * 60 + ts.minute
    window_start_minute = (total_minutes // window_minutes) * window_minutes
    window_start = ts.replace(
        hour=window_start_minute // 60,
        minute=window_start_minute % 60,
        second=0,
        microsecond=0,
    )
    window_end = window_start + timedelta(minutes=window_minutes)
    size_label = f"{window_minutes}m"
    return f"{window_start.isoformat()}|{window_end.isoformat()}|{size_label}|{service}|{level}"


def _build_aggregation_payloads() -> list[dict]:
    """Convert the current counter state into a list of aggregation dicts."""
    payloads: list[dict] = []
    for key, count in _counters.items():
        parts = key.split("|")
        payloads.append({
            "window_start": parts[0],
            "window_end": parts[1],
            "window_size": parts[2],
            "service": parts[3],
            "level": parts[4],
            "count": count,
        })
    return payloads


@app.agent(processed_logs_topic)
async def aggregate_logs(stream):
    """Maintain tumbling-window counters and emit aggregations periodically."""
    global _messages_since_emit
    async for event in stream:
        try:
            log_data = json.loads(event)
            timestamp_str = log_data.get(
                "timestamp", datetime.now(timezone.utc).isoformat()
            )
            service = log_data.get("service", "unknown")
            level = log_data.get("level", "INFO")

            for wm in WINDOW_SIZES_MINUTES:
                key = _window_key(timestamp_str, wm, service, level)
                _counters[key] += 1

            _messages_since_emit += 1

            if _messages_since_emit >= EMIT_EVERY_N:
                for payload in _build_aggregation_payloads():
                    await aggregated_topic.send(
                        value=json.dumps(payload).encode()
                    )
                _counters.clear()
                _messages_since_emit = 0
                logger.info("Emitted aggregation payloads")
        except Exception:
            logger.exception("aggregate_logs: failed to process event")
