"""
enrichment.py  (v2)

Text enrichment stage layered on top of the v1 consumer:
  * language detection        (langdetect)
  * keyword extraction        (KeyBERT, top-N per review)
  * near-duplicate filtering  (normalized text hash)

The Enricher is imported by consumer.py only when ENRICHMENT_ENABLED=true, so
v1 has no dependency on the heavier ML libraries here.

KeyBERT pulls in sentence-transformers + torch the first time it runs and will
download the embedding model (default: all-MiniLM-L6-v2). Allow time/network on
first use, or pre-bake the model into your container image.
"""
from __future__ import annotations

import hashlib
import logging
import re

import config

log = logging.getLogger("enrichment")

_WS = re.compile(r"\s+")
_PUNCT = re.compile(r"[^\w\s]")


def normalize_text(text: str) -> str:
    """Lowercase, strip punctuation, collapse whitespace -- used for dedup hashing."""
    text = (text or "").lower()
    text = _PUNCT.sub("", text)
    text = _WS.sub(" ", text).strip()
    return text


def text_hash(text: str) -> str:
    return hashlib.sha256(normalize_text(text).encode("utf-8")).hexdigest()


class Enricher:
    def __init__(self, top_n: int | None = None, dedup: bool | None = None) -> None:
        self.top_n = top_n if top_n is not None else config.KEYBERT_TOP_N
        self.dedup = dedup if dedup is not None else config.DEDUP_ENABLED
        self._seen_hashes: set[str] = set()

        # langdetect is deterministic only with a fixed seed.
        from langdetect import DetectorFactory

        DetectorFactory.seed = 0
        self._detect = self._load_langdetect()
        self._kw_model = self._load_keybert()

    # ----- lazy model loaders ------------------------------------------------
    @staticmethod
    def _load_langdetect():
        from langdetect import detect

        def _safe_detect(text: str) -> str:
            try:
                return detect(text) if text and text.strip() else "unknown"
            except Exception:
                return "unknown"

        return _safe_detect

    def _load_keybert(self):
        try:
            from keybert import KeyBERT

            log.info("loading KeyBERT model '%s' ...", config.KEYBERT_MODEL)
            return KeyBERT(model=config.KEYBERT_MODEL)
        except Exception as exc:  # pragma: no cover
            log.warning("KeyBERT unavailable (%s); keywords will be empty", exc)
            return None

    # ----- enrichment --------------------------------------------------------
    def extract_keywords(self, text: str) -> list[str]:
        if not self._kw_model or not text:
            return []
        try:
            pairs = self._kw_model.extract_keywords(
                text,
                keyphrase_ngram_range=(1, 2),
                stop_words="english",
                top_n=self.top_n,
            )
            return [kw for kw, _score in pairs]
        except Exception as exc:  # pragma: no cover
            log.debug("keyword extraction failed: %s", exc)
            return []

    def enrich(self, record: dict) -> dict | None:
        """Add language / keywords / text_hash. Return None if a duplicate."""
        text = record.get("text", "")
        h = text_hash(text)

        if self.dedup:
            if h in self._seen_hashes:
                log.debug("dropping duplicate review %s", record.get("review_id"))
                return None
            self._seen_hashes.add(h)

        record["text_hash"] = h
        record["language"] = self._detect(text)
        record["keywords"] = self.extract_keywords(text)
        return record
