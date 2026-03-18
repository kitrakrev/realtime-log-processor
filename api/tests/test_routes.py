"""Tests for the FastAPI query layer routes."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from api.main import app, get_db


def _mock_db():
    """Return a mock database session."""
    db = MagicMock()
    # Default: queries return empty lists
    db.query.return_value.filter.return_value.order_by.return_value.offset.return_value.limit.return_value.all.return_value = []
    db.query.return_value.order_by.return_value.offset.return_value.limit.return_value.all.return_value = []
    db.query.return_value.filter.return_value.order_by.return_value.all.return_value = []
    db.query.return_value.order_by.return_value.all.return_value = []
    return db


@pytest.fixture()
def client():
    """Create a test client with a mocked database dependency."""
    db = _mock_db()
    app.dependency_overrides[get_db] = lambda: db
    yield TestClient(app)
    app.dependency_overrides.clear()


class TestHealthRoute:
    """Tests for the /health endpoint."""

    def test_health_returns_ok(self, client: TestClient) -> None:
        response = client.get("/health")
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ok"
        assert body["database"] == "connected"


class TestLogsRoute:
    """Tests for the /api/logs endpoint."""

    def test_empty_query(self, client: TestClient) -> None:
        response = client.get("/api/logs")
        assert response.status_code == 200
        assert response.json() == []

    def test_with_filters(self) -> None:
        now = datetime.now(timezone.utc)

        mock_row = MagicMock()
        mock_row.id = 1
        mock_row.timestamp = now
        mock_row.level = "ERROR"
        mock_row.service = "auth-service"
        mock_row.message = "Connection refused"
        mock_row.trace_id = "abc123"
        mock_row.span_id = "span1"
        mock_row.metadata = {"host": "server-01"}
        mock_row.processed_at = now

        db = _mock_db()
        # Chain for: query -> filter -> filter -> order_by -> offset -> limit -> all
        q = db.query.return_value
        q.filter.return_value = q
        q.order_by.return_value = q
        q.offset.return_value = q
        q.limit.return_value.all.return_value = [mock_row]

        app.dependency_overrides[get_db] = lambda: db
        client = TestClient(app)

        response = client.get("/api/logs", params={"level": "ERROR", "service": "auth-service"})

        assert response.status_code == 200
        data = response.json()
        assert len(data) == 1
        assert data[0]["level"] == "ERROR"
        assert data[0]["service"] == "auth-service"
        assert data[0]["message"] == "Connection refused"

        app.dependency_overrides.clear()
