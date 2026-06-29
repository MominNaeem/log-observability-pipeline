import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import KafkaError
import structlog

log = structlog.get_logger()
fake = Faker()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "log-events"

SERVICES = [
    {"name": "auth-service", "version": "2.1.4"},
    {"name": "api-gateway", "version": "1.8.0"},
    {"name": "payment-service", "version": "3.0.1"},
]

LOG_LEVELS = ["DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR"]

AUTH_MESSAGES = {
    "DEBUG": ["Token validation started", "Session cache checked", "JWT decode attempt"],
    "INFO": ["User authenticated successfully", "Token refreshed", "Session created", "Login successful"],
    "WARN": ["Failed login attempt", "Token expiring soon", "Rate limit approaching"],
    "ERROR": ["Authentication failed: invalid credentials", "Token validation error", "Session expired"],
}

GATEWAY_MESSAGES = {
    "DEBUG": ["Route resolution started", "Upstream selected", "Header transformation applied"],
    "INFO": ["Request proxied successfully", "Cache hit", "Load balancer routed", "Response returned"],
    "WARN": ["Slow upstream response", "Circuit breaker half-open", "Retry attempt"],
    "ERROR": ["Upstream timeout", "Circuit breaker open", "502 Bad Gateway", "Rate limit exceeded"],
}

PAYMENT_MESSAGES = {
    "DEBUG": ["Payment context initialized", "Fraud score computed", "Currency conversion called"],
    "INFO": ["Payment processed successfully", "Refund issued", "Subscription renewed", "Invoice generated"],
    "WARN": ["Payment retry scheduled", "Chargeback risk elevated", "3DS challenge triggered"],
    "ERROR": ["Payment declined", "Card validation failed", "Processor timeout", "Insufficient funds"],
}

SERVICE_MESSAGES = {
    "auth-service": AUTH_MESSAGES,
    "api-gateway": GATEWAY_MESSAGES,
    "payment-service": PAYMENT_MESSAGES,
}

STATUS_CODE_WEIGHTS = {
    "DEBUG": [(200, 80), (201, 10), (400, 5), (500, 5)],
    "INFO": [(200, 70), (201, 15), (204, 10), (302, 5)],
    "WARN": [(429, 40), (503, 30), (408, 20), (400, 10)],
    "ERROR": [(500, 50), (502, 20), (503, 20), (504, 10)],
}

DURATION_RANGES = {
    "DEBUG": (1, 50),
    "INFO": (10, 300),
    "WARN": (200, 2000),
    "ERROR": (500, 5000),
}


def weighted_status_code(level):
    options = STATUS_CODE_WEIGHTS[level]
    codes = [c for c, _ in options]
    weights = [w for _, w in options]
    return random.choices(codes, weights=weights, k=1)[0]


def generate_log(service_config):
    level = random.choice(LOG_LEVELS)
    service_name = service_config["name"]
    messages = SERVICE_MESSAGES[service_name][level]
    low, high = DURATION_RANGES[level]
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": service_name,
        "version": service_config["version"],
        "trace_id": str(uuid.uuid4()),
        "span_id": str(uuid.uuid4())[:16],
        "message": random.choice(messages),
        "duration_ms": round(random.uniform(low, high), 2),
        "status_code": weighted_status_code(level),
        "user_id": fake.uuid4(),
    }


def make_producer():
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3,
                max_block_ms=10000,
            )
            log.info("kafka_connected", servers=KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except KafkaError as e:
            log.warning("kafka_connect_failed", error=str(e), retry_in=5)
            time.sleep(5)


def on_send_success(record_metadata):
    log.debug(
        "message_sent",
        topic=record_metadata.topic,
        partition=record_metadata.partition,
        offset=record_metadata.offset,
    )


def on_send_error(exc):
    log.error("message_send_failed", error=str(exc))


def main():
    producer = make_producer()
    sent = 0
    start = time.time()

    try:
        while True:
            service = random.choice(SERVICES)
            entry = generate_log(service)
            producer.send(TOPIC, value=entry).add_callback(on_send_success).add_errback(on_send_error)
            sent += 1

            if sent % 100 == 0:
                elapsed = time.time() - start
                log.info("throughput", sent=sent, elapsed_s=round(elapsed, 1), rate=round(sent / elapsed, 1))

            time.sleep(0.1)
    except KeyboardInterrupt:
        log.info("shutting_down", total_sent=sent)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
