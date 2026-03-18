.PHONY: up down up-spark up-monitoring produce produce-voice stream spark-job api test test-load test-stress dev seed migrate lint

# ---------------------------------------------------------------------------
# Core services
# ---------------------------------------------------------------------------

up:
	docker compose up -d --build

down:
	docker compose down -v

# ---------------------------------------------------------------------------
# Extended stacks
# ---------------------------------------------------------------------------

up-spark:
	docker compose -f docker-compose.yml -f docker-compose.spark.yml up -d --build

up-monitoring:
	docker compose -f docker-compose.yml -f docker-compose.monitoring.yml up -d --build

# ---------------------------------------------------------------------------
# Producers
# ---------------------------------------------------------------------------

produce:
	python -m producer.log_producer

produce-voice:
	python -m producer.voice_producer

# ---------------------------------------------------------------------------
# Streaming & batch
# ---------------------------------------------------------------------------

stream:
	faust -A streaming.faust_app worker -l info

spark-job:
	spark-submit --master local[*] spark/batch_job.py

# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

api:
	uvicorn api.main:app --reload --host 0.0.0.0 --port 8000

# ---------------------------------------------------------------------------
# Testing
# ---------------------------------------------------------------------------

test:
	python -m pytest tests/ voice/tests/ -v

test-load:
	locust -f tests/test_load.py --headless -u 50 -r 10 --run-time 60s

test-stress:
	locust -f tests/test_stress.py --headless -u 200 -r 50 --run-time 120s

# ---------------------------------------------------------------------------
# Dev utilities
# ---------------------------------------------------------------------------

dev:
	pip install -e ".[dev]"

seed:
	python -m scripts.seed

migrate:
	alembic upgrade head

lint:
	ruff check .
	mypy .
