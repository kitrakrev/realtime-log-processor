"""Faust application for real-time log stream processing."""
import os
import faust

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka://localhost:9092")
app = faust.App("log-pipeline", broker=KAFKA_BROKER, store="memory://", topic_partitions=3)

raw_logs_topic = app.topic("logs.raw", value_type=bytes)
processed_logs_topic = app.topic("logs.processed", value_type=bytes)
voice_logs_topic = app.topic("logs.voice.raw", value_type=bytes)
aggregated_topic = app.topic("logs.aggregated", value_type=bytes)
traces_topic = app.topic("traces.spans", value_type=bytes)
dlq_topic = app.topic("logs.dlq", value_type=bytes)
