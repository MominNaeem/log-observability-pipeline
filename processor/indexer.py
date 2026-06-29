import os

import structlog
from elasticsearch import Elasticsearch
from elasticsearch.helpers import bulk

log = structlog.get_logger()

ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
INDEX_NAME = "log-events"

INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "timestamp": {"type": "date"},
            "ingested_at": {"type": "date"},
            "level": {"type": "keyword"},
            "log_level_num": {"type": "integer"},
            "service": {"type": "keyword"},
            "version": {"type": "keyword"},
            "environment": {"type": "keyword"},
            "trace_id": {"type": "keyword"},
            "span_id": {"type": "keyword"},
            "message": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 512}}},
            "duration_ms": {"type": "float"},
            "status_code": {"type": "integer"},
            "user_id": {"type": "keyword"},
            "geo": {
                "properties": {
                    "country": {"type": "keyword"},
                }
            },
        }
    },
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "5s",
    },
}


def _get_client() -> Elasticsearch:
    return Elasticsearch(ELASTICSEARCH_URL, request_timeout=30)


def ensure_index(client: Elasticsearch):
    if not client.indices.exists(index=INDEX_NAME):
        client.indices.create(index=INDEX_NAME, body=INDEX_MAPPING)
        log.info("index_created", index=INDEX_NAME)


def bulk_index(documents: list[dict]):
    if not documents:
        return

    client = _get_client()
    ensure_index(client)

    actions = [
        {
            "_index": INDEX_NAME,
            "_source": doc,
        }
        for doc in documents
    ]

    success, errors = bulk(client, actions, raise_on_error=False, raise_on_exception=False)

    if errors:
        log.error("bulk_index_errors", count=len(errors), sample=errors[:3])

    log.info("bulk_indexed", success=success, failed=len(errors) if errors else 0)
    return success, errors
