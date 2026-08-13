"""Tests for sentiment scoring, malformed-record handling, and the sink.

Covers GAPS.md T1 (pure functions), B1 (a bad record must not crash the
consumer) and A2 (idle/forced flush).
"""
from __future__ import annotations

import json

import pytest

import config
import consumer
from consumer import (
    MicroBatchSink,
    RecordValidationError,
    enrich_record,
    score_sentiment,
    validate_record,
)


class TestScoreSentiment:
    def test_positive_text(self):
        label, score = score_sentiment("Absolutely love this, works flawlessly!")
        assert label == "positive"
        assert score > 0.05

    def test_negative_text(self):
        label, score = score_sentiment("Terrible, it broke and support was awful.")
        assert label == "negative"
        assert score < -0.05

    def test_neutral_text(self):
        label, score = score_sentiment("The package arrived on Tuesday.")
        assert label == "neutral"
        assert -0.05 < score < 0.05

    @pytest.mark.parametrize("empty", ["", None])
    def test_empty_text_is_neutral_not_a_crash(self, empty):
        label, score = score_sentiment(empty)
        assert label == "neutral"
        assert score == 0.0

    def test_score_is_rounded_to_four_places(self):
        _, score = score_sentiment("good")
        assert score == round(score, 4)

    def test_returns_label_and_float_contract(self):
        """Downstream code relies on exactly this (label, compound) shape."""
        result = score_sentiment("fine")
        assert isinstance(result, tuple) and len(result) == 2
        assert isinstance(result[0], str) and isinstance(result[1], float)


class TestEnrichRecord:
    def test_attaches_sentiment_fields(self):
        out = enrich_record({"review_id": "1", "text": "love it"})
        assert out["sentiment_label"] == "positive"
        assert isinstance(out["sentiment_score"], float)
        assert out["processed_at"].endswith("+00:00")

    def test_record_without_text_is_rejected(self):
        """A textless record has nothing to score; it is dead-lettered rather
        than written to the warehouse as a bogus 'neutral' row (GAPS.md S7)."""
        with pytest.raises(RecordValidationError):
            enrich_record({"review_id": "1"})


class TestValidateRecord:
    """GAPS.md S7: a light schema check before untrusted data reaches S3."""

    def test_accepts_a_well_formed_record(self):
        rec = {"review_id": "1", "text": "fine", "star_rating": 4}
        assert validate_record(rec)["review_id"] == "1"

    @pytest.mark.parametrize("missing", ["review_id", "text"])
    def test_rejects_missing_required_keys(self, missing):
        rec = {"review_id": "1", "text": "hello"}
        del rec[missing]
        with pytest.raises(RecordValidationError, match=missing):
            validate_record(rec)

    def test_rejects_null_required_value(self):
        with pytest.raises(RecordValidationError):
            validate_record({"review_id": "1", "text": None})

    def test_rejects_non_string_text(self):
        with pytest.raises(RecordValidationError, match="must be a string"):
            validate_record({"review_id": "1", "text": {"nested": "object"}})

    def test_rejects_non_dict_payload(self):
        with pytest.raises(RecordValidationError):
            validate_record(["not", "a", "record"])

    def test_truncates_oversized_text(self):
        rec = validate_record({"review_id": "1", "text": "x" * 50_000})
        assert len(rec["text"]) == consumer.MAX_TEXT_CHARS

    def test_coerces_numeric_string_star_rating(self):
        assert validate_record({"review_id": "1", "text": "t", "star_rating": "4"})[
            "star_rating"
        ] == 4

    def test_unparseable_star_rating_becomes_none(self):
        assert validate_record(
            {"review_id": "1", "text": "t", "star_rating": "not a number"}
        )["star_rating"] is None

    def test_null_star_rating_allowed_for_social(self):
        """Social comments legitimately have no rating."""
        assert validate_record({"review_id": "1", "text": "t", "star_rating": None})[
            "star_rating"
        ] is None


class TestRejectHandling:
    """GAPS.md B1: malformed records are counted and dead-lettered, not fatal."""

    def test_log_reject_increments_counter_and_writes_file(self, tmp_path, monkeypatch):
        reject_file = tmp_path / "rejects.jsonl"
        monkeypatch.setattr(consumer, "REJECT_LOG_PATH", str(reject_file))
        monkeypatch.setattr(consumer, "_reject_count", 0)

        consumer._log_reject("{bad json", "json decode error: test")

        assert consumer._reject_count == 1
        written = json.loads(reject_file.read_text(encoding="utf-8").strip())
        assert written["raw"] == "{bad json"
        assert "json decode error" in written["reason"]
        assert "rejected_at" in written

    def test_reject_write_failure_is_swallowed(self, monkeypatch):
        """A dead-letter disk problem must not become a pipeline outage."""
        monkeypatch.setattr(consumer, "REJECT_LOG_PATH", "/nonexistent-dir/x/rejects.jsonl")
        monkeypatch.setattr(consumer, "_reject_count", 0)
        consumer._log_reject("payload", "reason")  # must not raise
        assert consumer._reject_count == 1


class TestMicroBatchSink:
    @pytest.fixture
    def local_sink(self, tmp_path, monkeypatch):
        monkeypatch.setattr(config, "LOCAL_MODE", True)
        monkeypatch.setattr(config, "LOCAL_SINK_DIR", str(tmp_path))
        monkeypatch.setattr(config, "S3_PREFIX", "reviews/raw")
        return tmp_path

    def test_buffers_below_thresholds(self, local_sink, monkeypatch):
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 100)
        monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 3600)
        sink = MicroBatchSink()
        sink.add({"review_id": "1"})
        assert list(local_sink.glob("*.json")) == []

    def test_flushes_on_record_count(self, local_sink, monkeypatch):
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 3)
        monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 3600)
        sink = MicroBatchSink()
        for i in range(3):
            sink.add({"review_id": str(i)})
        files = list(local_sink.glob("*.json"))
        assert len(files) == 1
        lines = files[0].read_text(encoding="utf-8").strip().split("\n")
        assert len(lines) == 3
        assert json.loads(lines[0])["review_id"] == "0"

    def test_forced_flush_writes_partial_batch(self, local_sink, monkeypatch):
        """GAPS.md A2: flush() (atexit / shutdown) must drain the buffer."""
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 500)
        monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 3600)
        sink = MicroBatchSink()
        sink.add({"review_id": "only-one"})
        sink.flush()
        files = list(local_sink.glob("*.json"))
        assert len(files) == 1
        assert json.loads(files[0].read_text(encoding="utf-8").strip())["review_id"] == "only-one"

    def test_idle_time_flush(self, local_sink, monkeypatch):
        """GAPS.md A2: elapsed time alone must trigger a flush."""
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 500)
        monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 0)  # everything is 'overdue'
        sink = MicroBatchSink()
        sink.add({"review_id": "1"})
        sink._maybe_flush()
        assert len(list(local_sink.glob("*.json"))) >= 1

    def test_flush_on_empty_buffer_is_a_noop(self, local_sink):
        sink = MicroBatchSink()
        sink.flush()
        assert list(local_sink.glob("*.json")) == []

    def test_rapid_flushes_do_not_overwrite_each_other(self, local_sink, monkeypatch):
        """Regression: batch keys were timestamped to the second only, so
        several batches flushed within one second collided and silently
        overwrote each other -- data loss in the local sink and in S3."""
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 2)
        monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 3600)
        sink = MicroBatchSink()
        for i in range(10):  # 5 batches, all inside the same second
            sink.add({"review_id": str(i)})

        files = list(local_sink.glob("*.json"))
        assert len(files) == 5
        seen = []
        for path in files:
            seen += [
                json.loads(line)["review_id"]
                for line in path.read_text(encoding="utf-8").strip().split("\n")
            ]
        assert sorted(seen, key=int) == [str(i) for i in range(10)]

    def test_output_is_newline_delimited_json(self, local_sink, monkeypatch):
        """Snowpipe's COPY depends on exactly this format."""
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 2)
        monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 3600)
        sink = MicroBatchSink()
        sink.add({"review_id": "1", "text": "a"})
        sink.add({"review_id": "2", "text": "b"})
        content = list(local_sink.glob("*.json"))[0].read_text(encoding="utf-8")
        assert content.endswith("\n")
        for line in content.strip().split("\n"):
            json.loads(line)  # each line independently parseable
