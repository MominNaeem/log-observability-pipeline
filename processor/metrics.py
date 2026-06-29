import os
import time

from prometheus_client import Counter, Gauge, Histogram, start_http_server

PROMETHEUS_PORT = int(os.getenv("PROMETHEUS_PORT", "8000"))

logs_processed_total = Counter(
    "logs_processed_total",
    "Total number of log records successfully processed",
    ["service", "level"],
)

logs_failed_total = Counter(
    "logs_failed_total",
    "Total number of log records that failed processing or validation",
)

processing_duration_seconds = Histogram(
    "processing_duration_seconds",
    "Time spent processing a single log record end-to-end",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
)

kafka_consumer_lag = Gauge(
    "kafka_consumer_lag",
    "Estimated number of messages behind the latest offset in Kafka",
    ["topic", "partition"],
)


def start_metrics_server():
    start_http_server(PROMETHEUS_PORT)


def record_log(log_entry: dict, duration: float):
    service = log_entry.get("service", "unknown")
    level = log_entry.get("level", "UNKNOWN").lower()
    logs_processed_total.labels(service=service, level=level).inc()
    processing_duration_seconds.observe(duration)
