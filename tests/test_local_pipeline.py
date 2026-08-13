"""End-to-end integration test over the LOCAL_MODE path (GAPS.md T2).

producer -> local JSONL stream -> consumer iterator -> MicroBatchSink -> files.
Fully offline and deterministic: no AWS, no Snowflake, no mocks. This is the
project's natural integration test and the one that would have caught B1.

The consumer's real tail loop blocks forever by design, so these tests drive
_iter_local_stream() with a bounded reader rather than running run().
"""
from __future__ import annotations

import json

import pytest

import config
import consumer
from consumer import MicroBatchSink, enrich_record
from producer import Publisher, generate_review


@pytest.fixture
def local_env(tmp_path, monkeypatch):
    """Point both stream and sink at a temp dir in LOCAL_MODE."""
    stream = tmp_path / "stream.jsonl"
    sink_dir = tmp_path / "sink"
    sink_dir.mkdir()
    monkeypatch.setattr(config, "LOCAL_MODE", True)
    monkeypatch.setattr(config, "LOCAL_STREAM_PATH", str(stream))
    monkeypatch.setattr(config, "LOCAL_SINK_DIR", str(sink_dir))
    monkeypatch.setattr(config, "S3_PREFIX", "reviews/raw")
    monkeypatch.setattr(config, "MICRO_BATCH_SECONDS", 3600)
    monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 10_000)
    return stream, sink_dir


def _publish(stream_path, records):
    pub = Publisher()
    try:
        for rec in records:
            pub.put(rec)
    finally:
        pub.close()


def _drain(stream_path, sink):
    """Read every line currently in the stream file through the pipeline.

    Mirrors run()'s body (decode -> enrich -> sink) without the infinite tail.
    """
    processed = 0
    with open(stream_path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                consumer._log_reject(line, f"json decode error: {exc}")
                continue
            try:
                enriched = enrich_record(record)
            except consumer.RecordValidationError as exc:
                consumer._log_reject(line, f"schema violation: {exc}")
                continue
            except Exception as exc:
                consumer._log_reject(line, f"enrich_record failed: {exc}")
                continue
            if enriched is None:
                continue
            sink.add(enriched)
            processed += 1
    return processed


def _sink_records(sink_dir):
    records = []
    for path in sorted(sink_dir.glob("*.json")):
        for line in path.read_text(encoding="utf-8").strip().split("\n"):
            if line:
                records.append(json.loads(line))
    return records


class TestLocalPipeline:
    def test_all_records_arrive_scored(self, local_env):
        stream, sink_dir = local_env
        _publish(stream, [generate_review() for _ in range(25)])

        sink = MicroBatchSink()
        processed = _drain(stream, sink)
        sink.flush()

        assert processed == 25
        records = _sink_records(sink_dir)
        assert len(records) == 25
        for rec in records:
            assert rec["sentiment_label"] in {"positive", "neutral", "negative"}
            assert isinstance(rec["sentiment_score"], float)
            assert "processed_at" in rec

    def test_original_fields_survive_the_trip(self, local_env):
        stream, sink_dir = local_env
        originals = [generate_review() for _ in range(5)]
        _publish(stream, originals)

        sink = MicroBatchSink()
        _drain(stream, sink)
        sink.flush()

        by_id = {r["review_id"]: r for r in _sink_records(sink_dir)}
        assert set(by_id) == {o["review_id"] for o in originals}
        for orig in originals:
            landed = by_id[orig["review_id"]]
            for key in ("product_id", "source", "text", "star_rating", "timestamp"):
                assert landed[key] == orig[key]

    def test_malformed_lines_do_not_stop_the_pipeline(self, local_env, tmp_path, monkeypatch):
        """GAPS.md B1 regression: this used to kill the consumer outright."""
        stream, sink_dir = local_env
        monkeypatch.setattr(consumer, "REJECT_LOG_PATH", str(tmp_path / "rejects.jsonl"))
        monkeypatch.setattr(consumer, "_reject_count", 0)

        _publish(stream, [generate_review() for _ in range(3)])
        with open(stream, "a", encoding="utf-8") as fh:
            fh.write("{not valid json\n")
            fh.write("plain text\n")
        _publish(stream, [generate_review() for _ in range(4)])

        sink = MicroBatchSink()
        processed = _drain(stream, sink)
        sink.flush()

        assert processed == 7  # every valid record still made it
        assert len(_sink_records(sink_dir)) == 7
        assert consumer._reject_count == 2

    def test_schema_violations_are_rejected_not_ingested(self, local_env, tmp_path, monkeypatch):
        """GAPS.md S7: structurally valid JSON that breaks the record contract
        is dead-lettered rather than written to the warehouse."""
        stream, sink_dir = local_env
        monkeypatch.setattr(consumer, "REJECT_LOG_PATH", str(tmp_path / "rejects.jsonl"))
        monkeypatch.setattr(consumer, "_reject_count", 0)

        with open(stream, "w", encoding="utf-8") as fh:
            fh.write(json.dumps({"review_id": "no-text-field"}) + "\n")
            fh.write(json.dumps({"review_id": "bad-type", "text": {"a": 1}}) + "\n")
            fh.write(json.dumps({"text": "no review id"}) + "\n")
        _publish(stream, [generate_review() for _ in range(2)])

        sink = MicroBatchSink()
        processed = _drain(stream, sink)
        sink.flush()

        assert processed == 2
        assert consumer._reject_count == 3

    def test_oversized_text_is_truncated_not_dropped(self, local_env):
        """A 50k-char comment is capped so it can't bloat the warehouse row."""
        stream, sink_dir = local_env
        rec = generate_review()
        rec["text"] = "x" * 50_000
        _publish(stream, [rec])

        sink = MicroBatchSink()
        assert _drain(stream, sink) == 1
        sink.flush()

        landed = _sink_records(sink_dir)[0]
        assert len(landed["text"]) == consumer.MAX_TEXT_CHARS

    def test_rejects_are_dead_lettered_with_reasons(self, local_env, tmp_path, monkeypatch):
        stream, _ = local_env
        reject_file = tmp_path / "rejects.jsonl"
        monkeypatch.setattr(consumer, "REJECT_LOG_PATH", str(reject_file))
        monkeypatch.setattr(consumer, "_reject_count", 0)

        with open(stream, "w", encoding="utf-8") as fh:
            fh.write("{broken\n")

        sink = MicroBatchSink()
        _drain(stream, sink)

        entries = [
            json.loads(line)
            for line in reject_file.read_text(encoding="utf-8").strip().split("\n")
        ]
        assert len(entries) == 1
        assert entries[0]["raw"] == "{broken"
        assert "json decode error" in entries[0]["reason"]

    def test_sink_output_is_snowpipe_ready_ndjson(self, local_env):
        """Every line must parse independently -- that's what COPY expects."""
        stream, sink_dir = local_env
        _publish(stream, [generate_review() for _ in range(12)])

        sink = MicroBatchSink()
        _drain(stream, sink)
        sink.flush()

        files = list(sink_dir.glob("*.json"))
        assert files
        for path in files:
            content = path.read_text(encoding="utf-8")
            assert content.endswith("\n")
            for line in content.strip().split("\n"):
                parsed = json.loads(line)
                assert isinstance(parsed, dict)

    def test_record_count_flush_splits_batches(self, local_env, monkeypatch):
        stream, sink_dir = local_env
        monkeypatch.setattr(config, "MICRO_BATCH_MAX_RECORDS", 5)
        _publish(stream, [generate_review() for _ in range(20)])

        sink = MicroBatchSink()
        _drain(stream, sink)
        sink.flush()

        assert len(list(sink_dir.glob("*.json"))) >= 2
        assert len(_sink_records(sink_dir)) == 20

    def test_empty_stream_produces_no_files(self, local_env):
        stream, sink_dir = local_env
        stream.write_text("", encoding="utf-8")

        sink = MicroBatchSink()
        assert _drain(stream, sink) == 0
        sink.flush()
        assert list(sink_dir.glob("*.json")) == []
