"""Spark configuration for batch processing."""
import os

class SparkConfig:
    MASTER = os.getenv("SPARK_MASTER", "local[*]")
    APP_NAME = "log-pipeline-batch"
    KAFKA_BOOTSTRAP = os.getenv("KAFKA_BROKER", "localhost:9092")
    DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://logpipeline:secret@localhost:5432/logpipeline")
    PG_PROPERTIES = {
        "driver": "org.postgresql.Driver",
        "user": os.getenv("DB_USER", "logpipeline"),
        "password": os.getenv("DB_PASSWORD", "secret"),
    }
    CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints")
