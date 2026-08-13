"""Tests for the pure enrichment helpers + dedup behaviour (GAPS.md T1, A3).

These avoid constructing a real Enricher (which loads langdetect/KeyBERT); the
dedup tests drive the LRU logic through a lightweight stand-in built from the
same class with the model loaders patched out.
"""
from __future__ import annotations

from collections import OrderedDict

from enrichment import Enricher, normalize_text, text_hash


class TestNormalizeText:
    def test_lowercases_and_strips_punctuation(self):
        assert normalize_text("Great Product!!!") == "great product"

    def test_collapses_whitespace(self):
        assert normalize_text("too   many\t spaces\n") == "too many spaces"

    def test_handles_none_and_empty(self):
        assert normalize_text(None) == ""
        assert normalize_text("") == ""

    def test_keeps_word_characters_and_digits(self):
        assert normalize_text("Model 3 is great") == "model 3 is great"


class TestTextHash:
    def test_dedup_equivalence_across_punctuation_and_case(self):
        """The whole point of normalizing before hashing."""
        assert text_hash("Great product!!!") == text_hash("great product")
        assert text_hash("  GREAT   PRODUCT ") == text_hash("great product")

    def test_different_text_hashes_differently(self):
        assert text_hash("great product") != text_hash("terrible product")

    def test_is_stable_and_hex(self):
        h = text_hash("stable input")
        assert h == text_hash("stable input")
        assert len(h) == 64
        int(h, 16)  # raises if not hex


class TestDedup:
    def _make(self, monkeypatch, dedup=True, max_hashes=1000):
        """Build an Enricher without running __init__ (which loads langdetect
        and KeyBERT). Only the dedup/hash state matters for these tests."""
        e = Enricher.__new__(Enricher)
        e.top_n = 3
        e.dedup = dedup
        e._seen_hashes = OrderedDict()
        e._max_hashes = max_hashes
        e._warned_mock_dedup = False
        e._detect = lambda t: "en"
        e._kw_model = None
        return e

    def test_first_occurrence_passes_duplicate_dropped(self, monkeypatch):
        e = self._make(monkeypatch)
        first = e.enrich({"review_id": "1", "text": "Great product!"})
        assert first is not None
        assert first["text_hash"] == text_hash("Great product!")
        assert e.enrich({"review_id": "2", "text": "great product"}) is None

    def test_dedup_disabled_lets_duplicates_through(self, monkeypatch):
        e = self._make(monkeypatch, dedup=False)
        assert e.enrich({"review_id": "1", "text": "same"}) is not None
        assert e.enrich({"review_id": "2", "text": "same"}) is not None

    def test_hash_set_is_bounded(self, monkeypatch):
        """GAPS.md A3: the set must not grow without bound."""
        e = self._make(monkeypatch, max_hashes=10)
        for i in range(50):
            e.enrich({"review_id": str(i), "text": f"unique text number {i}"})
        assert len(e._seen_hashes) <= 10

    def test_eviction_is_least_recently_seen(self, monkeypatch):
        e = self._make(monkeypatch, max_hashes=2)
        e.enrich({"review_id": "a", "text": "alpha"})
        e.enrich({"review_id": "b", "text": "bravo"})
        # Touch alpha so bravo becomes the least-recently-used entry.
        assert e.enrich({"review_id": "a2", "text": "alpha"}) is None
        e.enrich({"review_id": "c", "text": "charlie"})
        # bravo evicted -> it is no longer recognised as a duplicate
        assert e.enrich({"review_id": "b2", "text": "bravo"}) is not None

    def test_enrich_attaches_expected_fields(self, monkeypatch):
        e = self._make(monkeypatch)
        out = e.enrich({"review_id": "1", "text": "hello world"})
        assert out["language"] == "en"
        assert out["keywords"] == []
        assert "text_hash" in out
