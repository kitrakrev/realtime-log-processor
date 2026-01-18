"""Log processing agent for enriching and routing raw log events."""
import json
import logging
from datetime import datetime, timezone

from streaming.faust_app import app, raw_logs_topic, processed_logs_topic, dlq_topic

logger = logging.getLogger(__name__)

PIPELINE_VERSION = "0.1.0"
MAX_RETRIES = 3

LEVEL_MAP = {
    "warn": "WARNING",
    "warning": "WARNING",
    "err": "ERROR",
    "error": "ERROR",
    "crit": "CRITICAL",
    "critical": "CRITICAL",
    "info": "INFO",
    "debug": "DEBUG",
    "fatal": "FATAL",
}


def enrich_log(log_data: dict) -> dict:
    """Enrich a log entry with processing metadata.

    Adds processed_at timestamp, pipeline_version, normalizes log level,
    and normalizes service name.
    """
    enriched = dict(log_data)

    enriched["processed_at"] = datetime.now(timezone.utc).isoformat()
    enriched["pipeline_version"] = PIPELINE_VERSION

    raw_level = enriched.get("level", "INFO").strip().lower()
    enriched["level"] = LEVEL_MAP.get(raw_level, raw_level.upper())

    if "service" in enriched:
        enriched["service"] = enriched["service"].strip().lower().replace(" ", "-")

    return enriched


@app.agent(raw_logs_topic)
async def process_raw_logs(stream):
    """Process raw log events: enrich and forward to processed topic."""
    async for event in stream:
        retries = 0
        while retries < MAX_RETRIES:
            try:
                log_data = json.loads(event)
                enriched = enrich_log(log_data)
                await processed_logs_topic.send(value=json.dumps(enriched).encode())
                logger.debug("Processed log event: %s", enriched.get("message", ""))
                break
            except Exception:
                retries += 1
                logger.warning(
                    "Failed to process log event (attempt %d/%d)",
                    retries,
                    MAX_RETRIES,
                    exc_info=True,
                )
                if retries >= MAX_RETRIES:
                    logger.error("Sending event to DLQ after %d retries", MAX_RETRIES)
                    await dlq_topic.send(value=event)
