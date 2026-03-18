"""FastAPI application for querying logs, metrics, and traces."""

from __future__ import annotations

import os

from fastapi import FastAPI
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://logpipeline:logpipeline@localhost:5432/logpipeline",
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def get_db():
    """Yield a database session, closing it when the request completes."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


app = FastAPI(
    title="Log Pipeline Query API",
    description="Query layer for logs, metrics, and distributed traces.",
    version="0.1.0",
)

# Import and include routers after app creation to avoid circular imports
from api.routes import health, logs, metrics, traces  # noqa: E402

app.include_router(logs.router, prefix="/api")
app.include_router(metrics.router, prefix="/api")
app.include_router(traces.router, prefix="/api")
app.include_router(health.router)
