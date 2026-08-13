"""
producer.py  (v1)

Generates realistic mock product reviews with Faker and publishes them to the
streaming bus at a configurable rate.

Usage:
    python producer.py                      # publish to Kinesis (uses config/.env)
    python producer.py --rate 25 --count 1000
    LOCAL_MODE=true python producer.py      # write to a local JSONL "stream"

Record schema (v1):
    review_id, product_id, source, text, star_rating, timestamp
v3 adds source_type / platform / author_id (hashed) / geo_region -- emitted here
too so the schema is forward-compatible; downstream tables decide what to keep.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import logging
import random
import sys
import time
import uuid
from datetime import datetime, timezone

from faker import Faker

import config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [producer] %(message)s"
)
log = logging.getLogger("producer")

fake = Faker()

# A small catalogue so product_id / source values repeat and aggregate nicely.
PRODUCTS = [f"PROD-{i:03d}" for i in range(1, 13)]
SOURCES = ["app_store", "google_play", "web_review", "support_ticket"]
GEO_REGIONS = ["NA", "EMEA", "APAC", "LATAM"]

# Phrase banks let us correlate star_rating with sentiment-bearing text so VADER
# produces a believable distribution rather than random noise.
POSITIVE = [
    "Absolutely love this, works flawlessly and exceeded my expectations.",
    "Fantastic value, the battery life is incredible and setup was painless.",
    "Best purchase I've made all year, the support team was super helpful.",
    "Smooth, fast, and reliable. Highly recommend to anyone on the fence.",
]
NEUTRAL = [
    "It's okay. Does what it says, nothing special either way.",
    "Decent product but the packaging could be better.",
    "Works as described. Took a while to figure out the settings.",
    "Average experience overall, might look at alternatives next time.",
]
NEGATIVE = [
    "Really disappointed, it stopped working after two days. Avoid.",
    "Terrible customer service and the app keeps crashing constantly.",
    "Waste of money, far worse than the previous version. Frustrating.",
    "Buggy, slow, and the latest update made everything worse.",
]


_warned_missing_hash_key = False


def hash_author(author: str) -> str:
    """Pseudonymize an author id with a keyed HMAC (GAPS.md S5).

    Usernames are enumerable, so an unsalted SHA-256 truncated to 16 hex chars
    was reversible by dictionary lookup. HMAC-SHA256 with a secret key from the
    environment, keeping the full digest, fixes both that and the collision
    odds of truncation. Connectors import this so all sources hash alike.
    """
    global _warned_missing_hash_key
    key = config.AUTHOR_HASH_KEY
    if not key:
        if not _warned_missing_hash_key:
            log.warning(
                "AUTHOR_HASH_KEY is not set -- author ids fall back to an "
                "unsalted hash, which is reversible for known usernames. "
                "Set AUTHOR_HASH_KEY in .env (see GAPS.md S5)."
            )
            _warned_missing_hash_key = True
        return hashlib.sha256((author or "").encode()).hexdigest()
    return hmac.new(
        key.encode(), (author or "").encode(), hashlib.sha256
    ).hexdigest()


def _make_text(star_rating: int) -> str:
    if star_rating >= 4:
        return random.choice(POSITIVE)
    if star_rating == 3:
        return random.choice(NEUTRAL)
    return random.choice(NEGATIVE)


def generate_review() -> dict:
    """Produce a single mock review record."""
    # Skew the star distribution to be realistic (most reviews are 4-5 stars).
    star_rating = random.choices([1, 2, 3, 4, 5], weights=[8, 7, 15, 30, 40])[0]
    source = random.choice(SOURCES)
    author_raw = fake.user_name()
    return {
        "review_id": str(uuid.uuid4()),
        "product_id": random.choice(PRODUCTS),
        "source": source,
        "text": _make_text(star_rating),
        "star_rating": star_rating,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        # forward-compatible v3 fields:
        "source_type": "mock",
        "platform": source,
        "author_id": hash_author(author_raw),
        "geo_region": random.choice(GEO_REGIONS),
    }


class Publisher:
    """Publishes records either to Kinesis or to a local JSONL file."""

    def __init__(self) -> None:
        self.local = config.LOCAL_MODE
        if self.local:
            log.info("LOCAL_MODE on -> writing to %s", config.LOCAL_STREAM_PATH)
            self._fh = open(config.LOCAL_STREAM_PATH, "a", encoding="utf-8")
            self._client = None
        else:
            import boto3  # imported lazily so local mode needs no AWS deps

            self._client = boto3.client("kinesis", region_name=config.AWS_REGION)
            self._fh = None
            log.info(
                "Publishing to Kinesis stream '%s' in %s",
                config.KINESIS_STREAM_NAME,
                config.AWS_REGION,
            )

    def put(self, record: dict) -> None:
        data = json.dumps(record)
        if self.local:
            self._fh.write(data + "\n")
            self._fh.flush()
            return
        # Partition by product_id so the v3 multi-shard layout distributes
        # evenly while keeping one product's records ordered within a shard.
        self._client.put_record(
            StreamName=config.KINESIS_STREAM_NAME,
            Data=(data + "\n").encode("utf-8"),
            PartitionKey=record.get("product_id", record["review_id"]),
        )

    def close(self) -> None:
        if self._fh:
            self._fh.close()


def run(rate: float, count: int | None) -> None:
    problems = config.validate_for("kinesis") if not config.LOCAL_MODE else []
    for p in problems:
        log.warning(p)

    publisher = Publisher()
    interval = 1.0 / rate if rate > 0 else 0.0
    sent = 0
    try:
        while count is None or sent < count:
            record = generate_review()
            publisher.put(record)
            sent += 1
            if sent % 50 == 0:
                log.info("published %d records", sent)
            if interval:
                time.sleep(interval)
    except KeyboardInterrupt:
        log.info("interrupted by user")
    finally:
        publisher.close()
        log.info("done. total published: %d", sent)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Mock review producer (v1)")
    parser.add_argument(
        "--rate", type=float, default=config.PRODUCE_RATE_PER_SEC,
        help="records per second (default from config)",
    )
    parser.add_argument(
        "--count", type=int, default=None,
        help="stop after N records (default: run forever)",
    )
    args = parser.parse_args(argv)
    run(args.rate, args.count)
    return 0


if __name__ == "__main__":
    sys.exit(main())
