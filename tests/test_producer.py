"""Tests for the record schema contract and author pseudonymization.

generate_review() defines the schema every downstream component depends on
(connectors, REVIEWS_RAW DDL, the REVIEWS_PIPE COPY list), so its keys are
worth pinning. Also covers GAPS.md S5 (HMAC author hashing).
"""
from __future__ import annotations

import json
import re
from datetime import datetime

import config
import producer
from producer import Publisher, generate_review, hash_author

# The exact contract mirrored by sql/snowpipe_setup.sql's COPY column list.
EXPECTED_KEYS = {
    "review_id",
    "product_id",
    "source",
    "text",
    "star_rating",
    "timestamp",
    "source_type",
    "platform",
    "author_id",
    "geo_region",
}


class TestGenerateReview:
    def test_emits_exactly_the_expected_schema(self):
        assert set(generate_review().keys()) == EXPECTED_KEYS

    def test_star_rating_in_range(self):
        for _ in range(50):
            assert generate_review()["star_rating"] in {1, 2, 3, 4, 5}

    def test_text_aligns_with_star_rating(self):
        """The phrase banks exist so VADER sees a believable distribution."""
        for _ in range(100):
            rec = generate_review()
            if rec["star_rating"] >= 4:
                assert rec["text"] in producer.POSITIVE
            elif rec["star_rating"] == 3:
                assert rec["text"] in producer.NEUTRAL
            else:
                assert rec["text"] in producer.NEGATIVE

    def test_timestamp_is_iso8601_utc(self):
        ts = generate_review()["timestamp"]
        parsed = datetime.fromisoformat(ts)
        assert parsed.tzinfo is not None
        assert parsed.utcoffset().total_seconds() == 0

    def test_review_id_is_unique(self):
        ids = {generate_review()["review_id"] for _ in range(200)}
        assert len(ids) == 200

    def test_v3_fields_populated_from_day_one(self):
        """Forward-compatibility: v3 needs no schema migration."""
        rec = generate_review()
        assert rec["source_type"] == "mock"
        assert rec["platform"] == rec["source"]
        assert rec["geo_region"] in producer.GEO_REGIONS

    def test_author_id_is_not_a_raw_username(self):
        assert re.fullmatch(r"[0-9a-f]{64}", generate_review()["author_id"])


class TestHashAuthor:
    def test_is_deterministic(self, monkeypatch):
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "secret-key")
        assert hash_author("alice") == hash_author("alice")

    def test_differs_per_author(self, monkeypatch):
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "secret-key")
        assert hash_author("alice") != hash_author("bob")

    def test_key_changes_the_digest(self, monkeypatch):
        """GAPS.md S5: the salt is what defeats a username dictionary lookup."""
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "key-one")
        first = hash_author("alice")
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "key-two")
        assert hash_author("alice") != first

    def test_keyed_hash_is_not_plain_sha256(self, monkeypatch):
        import hashlib

        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "secret-key")
        assert hash_author("alice") != hashlib.sha256(b"alice").hexdigest()

    def test_full_digest_not_truncated(self, monkeypatch):
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "secret-key")
        assert len(hash_author("alice")) == 64

    def test_falls_back_without_key(self, monkeypatch):
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "")
        monkeypatch.setattr(producer, "_warned_missing_hash_key", False)
        assert len(hash_author("alice")) == 64

    def test_handles_empty_author(self, monkeypatch):
        monkeypatch.setattr(config, "AUTHOR_HASH_KEY", "secret-key")
        assert len(hash_author("")) == 64


class TestLocalPublisher:
    def test_writes_newline_delimited_json(self, tmp_path, monkeypatch):
        stream = tmp_path / "stream.jsonl"
        monkeypatch.setattr(config, "LOCAL_MODE", True)
        monkeypatch.setattr(config, "LOCAL_STREAM_PATH", str(stream))

        pub = Publisher()
        try:
            pub.put({"review_id": "1", "text": "hello"})
            pub.put({"review_id": "2", "text": "world"})
        finally:
            pub.close()

        lines = stream.read_text(encoding="utf-8").strip().split("\n")
        assert len(lines) == 2
        assert json.loads(lines[0])["review_id"] == "1"
