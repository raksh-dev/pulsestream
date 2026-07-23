"""
connectors/reddit.py  (v3)

Streams comments from configured subreddits via PRAW, maps each comment to the
pipeline's review schema, and publishes to the same bus the mock producer uses.

Requires a Reddit "script" app (https://www.reddit.com/prefs/apps) and these
env vars: REDDIT_CLIENT_ID, REDDIT_CLIENT_SECRET, REDDIT_USER_AGENT,
plus REDDIT_SUBREDDITS (comma-separated).

Usage:
    python -m connectors.reddit
"""
from __future__ import annotations

import hashlib
import logging
import sys
from datetime import datetime, timezone

import config
from producer import Publisher  # reuse the v1 publisher (Kinesis or local)

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [reddit] %(message)s"
)
log = logging.getLogger("reddit")


def _to_record(comment) -> dict:
    """Map a PRAW comment to the pipeline record schema."""
    subreddit = str(comment.subreddit)
    author = str(comment.author) if comment.author else "deleted"
    return {
        "review_id": f"reddit_{comment.id}",
        "product_id": f"r/{subreddit}",   # treat subreddit as the 'product' axis
        "source": "reddit",
        "text": comment.body or "",
        "star_rating": None,              # no rating on social comments
        "timestamp": datetime.fromtimestamp(
            comment.created_utc, tz=timezone.utc
        ).isoformat(),
        "source_type": "social",
        "platform": "reddit",
        "author_id": hashlib.sha256(author.encode()).hexdigest()[:16],
        "geo_region": "unknown",
    }


def run() -> None:
    problems = config.validate_for("reddit")
    for p in problems:
        log.warning(p)
    if problems:
        log.error("missing Reddit credentials; aborting")
        return

    import praw

    reddit = praw.Reddit(
        client_id=config.REDDIT_CLIENT_ID,
        client_secret=config.REDDIT_CLIENT_SECRET,
        user_agent=config.REDDIT_USER_AGENT,
        check_for_async=False,
    )
    targets = "+".join(config.REDDIT_SUBREDDITS)
    log.info("streaming comments from r/%s", targets)

    publisher = Publisher()
    seen = 0
    try:
        for comment in reddit.subreddit(targets).stream.comments(skip_existing=True):
            try:
                publisher.put(_to_record(comment))
                seen += 1
                if seen % 25 == 0:
                    log.info("published %d reddit comments", seen)
            except Exception as exc:  # don't let one bad comment kill the stream
                log.debug("skip comment: %s", exc)
    except KeyboardInterrupt:
        log.info("interrupted by user")
    finally:
        publisher.close()
        log.info("done. total published: %d", seen)


if __name__ == "__main__":
    run()
    sys.exit(0)
