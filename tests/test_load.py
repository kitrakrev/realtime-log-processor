"""Locust load tests for sustained message throughput."""

from __future__ import annotations

import json
import time
import uuid

from locust import HttpUser, between, task


class LogAPIUser(HttpUser):
    """Simulates sustained log ingestion load against the API."""

    wait_time = between(0.1, 0.5)
    host = "http://localhost:8000"

    @task(3)
    def ingest_single_log(self) -> None:
        """POST a single log message."""
        payload = {
            "level": "INFO",
            "service": f"load-test-{uuid.uuid4().hex[:6]}",
            "message": f"Load test message at {time.time()}",
            "trace_id": uuid.uuid4().hex,
            "metadata": {"load_test": True},
        }
        self.client.post("/api/logs", json=payload)

    @task(1)
    def ingest_log_batch(self) -> None:
        """POST a batch of log messages."""
        messages = [
            {
                "level": "WARNING",
                "service": "load-test-batch",
                "message": f"Batch message {i}",
                "trace_id": uuid.uuid4().hex,
                "metadata": {"batch_index": i},
            }
            for i in range(10)
        ]
        payload = {
            "messages": messages,
            "batch_id": uuid.uuid4().hex,
            "source": "locust-load",
        }
        self.client.post("/api/logs/batch", json=payload)

    @task(2)
    def query_recent_logs(self) -> None:
        """GET recent logs to verify read path under load."""
        self.client.get("/api/logs?limit=20")

    @task(1)
    def health_check(self) -> None:
        """GET /health to baseline latency."""
        self.client.get("/health")
