"""
consumer.py  (v1, with v2 enrichment hook)

Reads records from the streaming bus, scores sentiment with VADER, optionally
runs the v2 enrichment stage, and writes enriched records to S3 (or the local
sink) as micro-batched newline-delimited JSON for Snowpipe to auto-ingest.

Usage:
    python consumer.py                     # consume Kinesis -> S3
    LOCAL_MODE=true python consumer.py     # consume local JSONL -> local sink
    ENRICHMENT_ENABLED=true python consumer.py   # turn on v2 enrichment

A micro-batch is flushed whenever MICRO_BATCH_SECONDS elapses OR
MICRO_BATCH_MAX_RECORDS records have accumulated, whichever comes first.

NOTE: This is a single-process shard-iterator consumer suitable for the MVP and
moderate volumes. For production / high throughput use the Kinesis Client
Library (KCL) or a Lambda event source mapping instead.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from io import StringIO

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

import config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [consumer] %(message)s"
)
log = logging.getLogger("consumer")

_analyzer = SentimentIntensityAnalyzer()

# Optional v2 enrichment. Imported lazily and only used when enabled, so v1 runs
# without langdetect / KeyBERT installed.
_enricher = None
if config.ENRICHMENT_ENABLED:
    try:
        from enrichment import Enricher

        _enricher = Enricher()
        log.info("enrichment stage ENABLED (v2)")
    except Exception as exc:  # pragma: no cover
        log.warning("enrichment requested but could not load: %s", exc)
        _enricher = None


def score_sentiment(text: str) -> tuple[str, float]:
    """Return (label, compound_score) using VADER's standard thresholds."""
    compound = _analyzer.polarity_scores(text or "")["compound"]
    if compound >= 0.05:
        label = "positive"
    elif compound <= -0.05:
        label = "negative"
    else:
        label = "neutral"
    return label, round(compound, 4)


def enrich_record(record: dict) -> dict | None:
    """Score sentiment and (optionally) run v2 enrichment.

    Returns the enriched record, or None if it was filtered (e.g. a duplicate).
    """
    label, score = score_sentiment(record.get("text", ""))
    record["sentiment_label"] = label
    record["sentiment_score"] = score
    record["processed_at"] = datetime.now(timezone.utc).isoformat()

    if _enricher is not None:
        record = _enricher.enrich(record)
        if record is None:  # dropped as duplicate
            return None
    return record


class MicroBatchSink:
    """Buffers enriched records and flushes them to S3 (or the local sink)."""

    def __init__(self) -> None:
        self.local = config.LOCAL_MODE
        self._buf: list[dict] = []
        self._last_flush = time.monotonic()
        if self.local:
            import os

            os.makedirs(config.LOCAL_SINK_DIR, exist_ok=True)
            self._s3 = None
            log.info("LOCAL_MODE on -> micro-batches to %s", config.LOCAL_SINK_DIR)
        else:
            import boto3

            self._s3 = boto3.client("s3", region_name=config.AWS_REGION)
            log.info("micro-batches -> s3://%s/%s", config.S3_BUCKET, config.S3_PREFIX)

    def add(self, record: dict) -> None:
        self._buf.append(record)
        self._maybe_flush()

    def _maybe_flush(self, force: bool = False) -> None:
        elapsed = time.monotonic() - self._last_flush
        if not self._buf:
            self._last_flush = time.monotonic()
            return
        if (
            force
            or len(self._buf) >= config.MICRO_BATCH_MAX_RECORDS
            or elapsed >= config.MICRO_BATCH_SECONDS
        ):
            self._flush()

    def _flush(self) -> None:
        if not self._buf:
            return
        now = datetime.now(timezone.utc)
        # Newline-delimited JSON -- the format Snowpipe's COPY expects.
        body = StringIO()
        for rec in self._buf:
            body.write(json.dumps(rec))
            body.write("\n")
        payload = body.getvalue().encode("utf-8")

        # Hive-style partition path keeps S3 browsable and Snowpipe-friendly.
        key = (
            f"{config.S3_PREFIX}/{now:%Y/%m/%d/%H}/"
            f"batch-{now:%Y%m%dT%H%M%S}-{len(self._buf)}.json"
        )
        if self.local:
            import os

            path = os.path.join(config.LOCAL_SINK_DIR, key.replace("/", "_"))
            with open(path, "wb") as fh:
                fh.write(payload)
            log.info("flushed %d records -> %s", len(self._buf), path)
        else:
            self._s3.put_object(Bucket=config.S3_BUCKET, Key=key, Body=payload)
            log.info("flushed %d records -> s3://%s/%s",
                     len(self._buf), config.S3_BUCKET, key)

        self._buf.clear()
        self._last_flush = time.monotonic()

    def flush(self) -> None:
        self._maybe_flush(force=True)


# --------------------------------------------------------------------------- #
# Record sources
# --------------------------------------------------------------------------- #
def _iter_local_stream():
    """Tail the local JSONL stream file (LOCAL_MODE)."""
    import os

    path = config.LOCAL_STREAM_PATH
    while not os.path.exists(path):
        log.info("waiting for local stream file %s ...", path)
        time.sleep(1)
    with open(path, "r", encoding="utf-8") as fh:
        # start at end so we behave like a 'LATEST' iterator
        fh.seek(0, os.SEEK_END)
        while True:
            line = fh.readline()
            if not line:
                time.sleep(0.25)
                continue
            line = line.strip()
            if line:
                yield json.loads(line)


def _iter_kinesis():
    """Poll all shards of the Kinesis stream and yield decoded records."""
    import boto3

    client = boto3.client("kinesis", region_name=config.AWS_REGION)
    shards = client.describe_stream(StreamName=config.KINESIS_STREAM_NAME)[
        "StreamDescription"
    ]["Shards"]
    iterators = {}
    for shard in shards:
        resp = client.get_shard_iterator(
            StreamName=config.KINESIS_STREAM_NAME,
            ShardId=shard["ShardId"],
            ShardIteratorType="LATEST",
        )
        iterators[shard["ShardId"]] = resp["ShardIterator"]
    log.info("polling %d shard(s)", len(iterators))

    while True:
        for shard_id, shard_it in list(iterators.items()):
            if shard_it is None:
                continue
            resp = client.get_records(ShardIterator=shard_it, Limit=500)
            for rec in resp.get("Records", []):
                for line in rec["Data"].decode("utf-8").splitlines():
                    line = line.strip()
                    if line:
                        yield json.loads(line)
            iterators[shard_id] = resp.get("NextShardIterator")
        time.sleep(1)  # respect Kinesis read throughput limits


def run() -> None:
    if not config.LOCAL_MODE:
        for p in config.validate_for("s3"):
            log.warning(p)

    sink = MicroBatchSink()
    source = _iter_local_stream() if config.LOCAL_MODE else _iter_kinesis()
    processed = 0
    try:
        for record in source:
            enriched = enrich_record(record)
            if enriched is None:
                continue
            sink.add(enriched)
            processed += 1
            if processed % 100 == 0:
                log.info("processed %d records", processed)
    except KeyboardInterrupt:
        log.info("interrupted by user")
    finally:
        sink.flush()
        log.info("done. total processed: %d", processed)


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description="Kinesis consumer + VADER (v1)").parse_args(argv)
    run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
