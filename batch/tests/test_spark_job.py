"""Tests for SparkConfig (no Spark installation required)."""
from batch.spark_config import SparkConfig


class TestSparkConfigDefaults:
    """Verify default values on SparkConfig."""

    def test_defaults(self):
        cfg = SparkConfig()
        assert cfg.MASTER == "local[*]"
        assert cfg.APP_NAME == "log-pipeline-batch"
        assert cfg.KAFKA_BOOTSTRAP == "localhost:9092"
        assert "postgresql://" in cfg.DATABASE_URL
        assert cfg.CHECKPOINT_DIR == "/tmp/spark-checkpoints"

    def test_pg_properties(self):
        cfg = SparkConfig()
        assert cfg.PG_PROPERTIES["driver"] == "org.postgresql.Driver"
        assert "user" in cfg.PG_PROPERTIES
        assert "password" in cfg.PG_PROPERTIES
