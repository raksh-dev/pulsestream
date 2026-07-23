"""
connectors/twitter.py  (v3)

Consumes the Twitter/X API v2 filtered stream (Tweepy StreamingClient), maps
matched tweets to the pipeline record schema, and publishes to the bus.

Requires a Twitter/X developer project with v2 access and a Bearer Token:
env var TWITTER_BEARER_TOKEN, plus TWITTER_KEYWORDS (comma-separated terms).

Note: the filtered stream needs at least Basic/Pro API access; the free tier's
streaming availability changes -- confirm your project's access level.

Usage:
    python -m connectors.twitter
"""
from __future__ import annotations

import hashlib
import logging
import sys
from datetime import datetime, timezone

import config
from producer import Publisher

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [twitter] %(message)s"
)
log = logging.getLogger("twitter")


def _to_record(tweet, matching_rule: str) -> dict:
    created = getattr(tweet, "created_at", None)
    ts = (created or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    author = str(getattr(tweet, "author_id", "unknown"))
    return {
        "review_id": f"tweet_{tweet.id}",
        "product_id": matching_rule or "twitter",
        "source": "twitter",
        "text": tweet.text or "",
        "star_rating": None,
        "timestamp": ts,
        "source_type": "social",
        "platform": "twitter",
        "author_id": hashlib.sha256(author.encode()).hexdigest()[:16],
        "geo_region": "unknown",
    }


def _build_stream(publisher: "Publisher"):
    import tweepy

    class PipelineStream(tweepy.StreamingClient):
        def on_tweet(self, tweet):  # noqa: N802 (tweepy callback name)
            try:
                publisher.put(_to_record(tweet, ""))
            except Exception as exc:
                log.debug("skip tweet: %s", exc)

        def on_errors(self, errors):  # noqa: N802
            log.warning("stream error: %s", errors)

        def on_connection_error(self):  # noqa: N802
            log.warning("connection error; tweepy will back off and retry")

    return PipelineStream(config.TWITTER_BEARER_TOKEN)


def _sync_rules(stream, keywords: list[str]) -> None:
    import tweepy

    existing = stream.get_rules()
    if existing and existing.data:
        stream.delete_rules([r.id for r in existing.data])
    rules = [tweepy.StreamRule(f'"{kw}" -is:retweet lang:en') for kw in keywords]
    stream.add_rules(rules)
    log.info("active rules: %s", [r.value for r in rules])


def run() -> None:
    problems = config.validate_for("twitter")
    for p in problems:
        log.warning(p)
    if problems:
        log.error("missing Twitter bearer token; aborting")
        return

    publisher = Publisher()
    stream = _build_stream(publisher)
    try:
        _sync_rules(stream, config.TWITTER_KEYWORDS)
        log.info("starting filtered stream for %s", config.TWITTER_KEYWORDS)
        # tweet_fields ensures created_at / author_id are populated.
        stream.filter(tweet_fields=["created_at", "author_id", "lang"])
    except KeyboardInterrupt:
        log.info("interrupted by user")
    finally:
        try:
            stream.disconnect()
        except Exception:
            pass
        publisher.close()


if __name__ == "__main__":
    run()
    sys.exit(0)
