"""Synthetic payment event generator.

Deterministic for a given seed, so tests and demos are reproducible.
All data is synthetic. Nothing here comes from a real system.
"""
import json
import random
import uuid
from datetime import datetime, timedelta, timezone

EVENT_TYPES = ["payment_completed", "payment_failed", "payment_initiated", "refund"]
EVENT_WEIGHTS = [0.70, 0.12, 0.15, 0.03]
CHANNELS = ["pos", "transfer", "card"]
MERCHANT_CATEGORIES = ["grocery", "fuel", "restaurant", "pharmacy", "telecom", "retail"]


def make_event(rng: random.Random, ts: datetime, n_accounts: int = 1000) -> dict:
    event_type = rng.choices(EVENT_TYPES, EVENT_WEIGHTS)[0]
    amount = round(rng.lognormvariate(8.5, 1.1), 2)  # skewed, like real payment sizes
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "ts": ts.isoformat(),
        "account_id": rng.randint(1, n_accounts),
        "type": event_type,
        "amount": amount,
        "currency": "NGN",
        "props": {
            "channel": rng.choice(CHANNELS),
            "merchant_category": rng.choice(MERCHANT_CATEGORIES),
        },
    }


def stream(count: int, seed: int = 42, start: datetime | None = None,
           n_accounts: int = 1000, step_ms: int = 250):
    """Yield `count` events with timestamps moving forward by about step_ms."""
    rng = random.Random(seed)
    ts = start or datetime(2026, 1, 1, tzinfo=timezone.utc)
    for _ in range(count):
        ts += timedelta(milliseconds=rng.randint(1, step_ms * 2))
        yield make_event(rng, ts, n_accounts)


def to_json(event: dict) -> str:
    return json.dumps(event, separators=(",", ":"))
