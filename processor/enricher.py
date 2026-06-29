import hashlib
from datetime import datetime, timezone

LEVEL_NUM_MAP = {
    "DEBUG": 10,
    "INFO": 20,
    "WARN": 30,
    "ERROR": 40,
}

GEO_COUNTRIES = ["CA", "US", "GB", "DE", "FR", "JP", "AU", "BR", "IN", "MX"]


def _geo_stub(user_id: str) -> str:
    digest = int(hashlib.md5(user_id.encode()).hexdigest(), 16)
    return GEO_COUNTRIES[digest % len(GEO_COUNTRIES)]


def enrich(log_entry: dict) -> dict:
    enriched = dict(log_entry)
    enriched["ingested_at"] = datetime.now(timezone.utc).isoformat()
    enriched["environment"] = "production"
    enriched["log_level_num"] = LEVEL_NUM_MAP.get(log_entry.get("level", "INFO"), 20)
    user_id = log_entry.get("user_id", "")
    enriched["geo"] = {"country": _geo_stub(user_id) if user_id else "CA"}
    return enriched
