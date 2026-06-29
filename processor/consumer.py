import json
import os
import time
from datetime import datetime, timezone

import structlog
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError

from enricher import enrich
from indexer import bulk_index
from metrics import kafka_consumer_lag, logs_failed_total, record_log, start_metrics_server

log = structlog.get_logger()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SOURCE_TOPIC = "log-events"
DEAD_LETTER_TOPIC = "log-dead-letter"
CONSUMER_GROUP = "log-pipeline-processor"
BATCH_SIZE = 100
FLUSH_INTERVAL_SECONDS = 5

REQUIRED_FIELDS = {"timestamp", "level", "service", "trace_id", "message"}
VALID_LEVELS = {"DEBUG", "INFO", "WARN", "ERROR"}


def validate(raw: dict) -> bool:
    if not REQUIRED_FIELDS.issubset(raw.keys()):
        return False
    if raw.get("level") not in VALID_LEVELS:
        return False
    return True


def make_consumer() -> KafkaConsumer:
    while True:
        try:
            consumer = KafkaConsumer(
                SOURCE_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                auto_commit_interval_ms=5000,
                value_deserializer=lambda b: b.decode("utf-8"),
                max_poll_records=200,
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000,
            )
            log.info("kafka_consumer_connected", topic=SOURCE_TOPIC, group=CONSUMER_GROUP)
            return consumer
        except KafkaError as e:
            log.warning("kafka_consumer_connect_failed", error=str(e), retry_in=5)
            time.sleep(5)


def make_dead_letter_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=1,
    )


def update_lag(consumer: KafkaConsumer):
    try:
        for tp in consumer.assignment():
            end_offsets = consumer.end_offsets([tp])
            position = consumer.position(tp)
            lag = end_offsets.get(tp, position) - position
            kafka_consumer_lag.labels(topic=tp.topic, partition=tp.partition).set(lag)
    except Exception as e:
        log.warning("lag_update_failed", error=str(e))


def main():
    start_metrics_server()
    consumer = make_consumer()
    dl_producer = make_dead_letter_producer()

    batch: list[dict] = []
    last_flush = time.monotonic()

    def flush_batch():
        nonlocal batch, last_flush
        if batch:
            bulk_index(batch)
            batch = []
        last_flush = time.monotonic()

    try:
        while True:
            records = consumer.poll(timeout_ms=1000)

            for _tp, messages in records.items():
                for message in messages:
                    t0 = time.monotonic()

                    try:
                        raw = json.loads(message.value)
                    except (json.JSONDecodeError, ValueError) as e:
                        log.warning("json_parse_error", error=str(e), raw=message.value[:200])
                        logs_failed_total.inc()
                        dl_producer.send(DEAD_LETTER_TOPIC, value={"raw": message.value, "error": str(e)})
                        continue

                    if not validate(raw):
                        log.warning("schema_validation_failed", fields=list(raw.keys()), level=raw.get("level"))
                        logs_failed_total.inc()
                        dl_producer.send(DEAD_LETTER_TOPIC, value={"raw": raw, "error": "schema_validation_failed"})
                        continue

                    enriched = enrich(raw)
                    batch.append(enriched)

                    duration = time.monotonic() - t0
                    record_log(enriched, duration)

            if len(batch) >= BATCH_SIZE or (time.monotonic() - last_flush) >= FLUSH_INTERVAL_SECONDS:
                flush_batch()

            update_lag(consumer)

    except KeyboardInterrupt:
        log.info("shutting_down")
        flush_batch()
    finally:
        consumer.close()
        dl_producer.flush()
        dl_producer.close()


if __name__ == "__main__":
    main()
