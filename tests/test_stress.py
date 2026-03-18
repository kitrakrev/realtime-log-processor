"""Locust stress tests for spike ingestion and recovery."""

from __future__ import annotations

import time
import uuid

from locust import HttpUser, LoadTestShape, between, task


class StressUser(HttpUser):
    """Simulates spike traffic to test system resilience and recovery."""

    wait_time = between(0.01, 0.1)
    host = "http://localhost:8000"

    @task(5)
    def rapid_ingest(self) -> None:
        """Rapid-fire log ingestion to stress the pipeline."""
        payload = {
            "level": "ERROR",
            "service": "stress-test",
            "message": f"Stress spike at {time.time()}",
            "trace_id": uuid.uuid4().hex,
            "metadata": {"stress": True, "ts": time.time()},
        }
        self.client.post("/api/logs", json=payload)

    @task(2)
    def burst_batch(self) -> None:
        """Large batch to test backpressure handling."""
        messages = [
            {
                "level": "CRITICAL",
                "service": "stress-test-batch",
                "message": f"Burst message {i}",
                "trace_id": uuid.uuid4().hex,
                "metadata": {"burst_index": i},
            }
            for i in range(50)
        ]
        payload = {
            "messages": messages,
            "batch_id": uuid.uuid4().hex,
            "source": "locust-stress",
        }
        self.client.post("/api/logs/batch", json=payload)

    @task(1)
    def query_under_stress(self) -> None:
        """Read path during high write load."""
        self.client.get("/api/logs?limit=50")


class SpikeLoadShape(LoadTestShape):
    """Custom load shape: ramp up, spike, cool down, verify recovery.

    Timeline (seconds):
      0-20   : Ramp from 0 to 50 users  (warm-up)
      20-40  : Spike to 200 users        (stress)
      40-60  : Drop to 20 users          (recovery)
      60-90  : Hold at 20 users          (steady-state check)
      90+    : Stop
    """

    stages = [
        {"duration": 20, "users": 50, "spawn_rate": 5},
        {"duration": 40, "users": 200, "spawn_rate": 50},
        {"duration": 60, "users": 20, "spawn_rate": 10},
        {"duration": 90, "users": 20, "spawn_rate": 1},
    ]

    def tick(self) -> tuple[int, float] | None:
        run_time = self.get_run_time()
        for stage in self.stages:
            if run_time < stage["duration"]:
                return stage["users"], stage["spawn_rate"]
        return None
