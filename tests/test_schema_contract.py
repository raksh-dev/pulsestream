"""The three-way record schema contract.

CLAUDE.md calls this the load-bearing invariant: producer.generate_review()
defines the record, the connectors must normalize to exactly the same shape,
and sql/snowpipe_setup.sql (REVIEWS_RAW columns + the REVIEWS_PIPE COPY list)
must mirror it. The pipe silently nulls missing fields and drops unknown ones,
so a drift here is invisible at runtime -- hence these tests.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

from connectors import reddit, twitter
from producer import generate_review

SQL = (Path(__file__).resolve().parent.parent / "sql" / "snowpipe_setup.sql").read_text(
    encoding="utf-8"
)

# Fields attached downstream of the producer, not by it.
CONSUMER_ADDS = {"sentiment_label", "sentiment_score", "processed_at"}
ENRICHMENT_ADDS = {"language", "keywords", "text_hash"}


def _copy_list_columns() -> set[str]:
    """Columns the Snowpipe COPY statement reads out of each JSON record."""
    return set(re.findall(r"\$1:(\w+)::", SQL))


class _FakeComment:
    """Duck-typed stand-in for a PRAW comment."""

    id = "abc123"
    body = "This product is great"
    created_utc = 1_700_000_000.0
    subreddit = "technology"
    author = "some_user"


class _FakeTweet:
    """Duck-typed stand-in for a Tweepy tweet."""

    id = 987654321
    text = "loving the new release"
    created_at = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    author_id = 4242


class TestProducerContract:
    def test_every_produced_field_is_loaded_by_the_pipe(self):
        produced = set(generate_review()) | CONSUMER_ADDS
        assert produced - _copy_list_columns() == set(), (
            "producer emits fields the COPY list ignores -- they would be "
            "silently dropped on ingest"
        )

    def test_every_pipe_column_is_populated_by_something(self):
        known = set(generate_review()) | CONSUMER_ADDS | ENRICHMENT_ADDS
        assert _copy_list_columns() - known == set(), (
            "COPY list references fields nothing produces -- they would load "
            "as silent NULLs"
        )

    def test_reviews_raw_declares_the_copy_columns(self):
        ddl = SQL.split("CREATE TABLE IF NOT EXISTS REVIEWS_RAW")[1].split(");")[0]
        declared = {m.lower() for m in re.findall(r"^\s+(\w+)\s+\w+", ddl, re.MULTILINE)}
        assert _copy_list_columns() - declared == set()


class TestConnectorContract:
    """Connectors must emit the producer's exact keys -- nothing downstream
    changes when a new source is added."""

    def test_reddit_matches_producer_schema(self):
        assert set(reddit._to_record(_FakeComment())) == set(generate_review())

    def test_twitter_matches_producer_schema(self):
        assert set(twitter._to_record(_FakeTweet(), "acme widget")) == set(
            generate_review()
        )

    def test_social_records_have_no_star_rating(self):
        assert reddit._to_record(_FakeComment())["star_rating"] is None
        assert twitter._to_record(_FakeTweet(), "kw")["star_rating"] is None

    def test_author_ids_are_hashed_not_raw(self):
        assert reddit._to_record(_FakeComment())["author_id"] != "some_user"
        assert twitter._to_record(_FakeTweet(), "kw")["author_id"] != "4242"

    def test_timestamps_are_iso8601_utc(self):
        for rec in (
            reddit._to_record(_FakeComment()),
            twitter._to_record(_FakeTweet(), "kw"),
        ):
            parsed = datetime.fromisoformat(rec["timestamp"])
            assert parsed.utcoffset().total_seconds() == 0

    def test_twitter_uses_the_matching_rule_as_product_id(self):
        """GAPS.md B6: this was hardcoded to the 'twitter' fallback."""
        assert twitter._to_record(_FakeTweet(), "acme widget")["product_id"] == (
            "acme widget"
        )

    def test_twitter_falls_back_when_no_rule(self):
        assert twitter._to_record(_FakeTweet(), "")["product_id"] == "twitter"


class TestRuleToProductId:
    """GAPS.md B6: rule tags are what make per-keyword grouping work."""

    class _Rule:
        def __init__(self, tag=None, value=None):
            self.tag = tag
            self.value = value

    def test_prefers_the_tag(self):
        rule = self._Rule(tag="acme widget", value='"acme widget" -is:retweet')
        assert twitter._rule_to_product_id([rule]) == "acme widget"

    def test_falls_back_to_the_query_value(self):
        assert twitter._rule_to_product_id([self._Rule(value="raw query")]) == "raw query"

    def test_handles_missing_rule_metadata(self):
        assert twitter._rule_to_product_id(None) == "twitter"
        assert twitter._rule_to_product_id([]) == "twitter"
