"""Console sink for printing processed log events."""
import json
import logging

from streaming.faust_app import app, processed_logs_topic

logger = logging.getLogger(__name__)


@app.agent(processed_logs_topic)
async def print_processed_logs(stream):
    """Print processed log events to console in a readable format."""
    async for event in stream:
        try:
            log_data = json.loads(event)
            level = log_data.get("level", "INFO")
            service = log_data.get("service", "unknown")
            message = log_data.get("message", "")
            timestamp = log_data.get("timestamp", "")
            print(f"[{timestamp}] {level:<8} {service}: {message}")
        except Exception:
            logger.exception("Failed to print log event")
