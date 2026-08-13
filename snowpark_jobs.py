"""
snowpark_jobs.py  (v2)

Snowpark Python transformation jobs that turn REVIEWS_RAW into analytics-ready
aggregates. Two jobs:

  1. hourly_rollup()      -> SENTIMENT_AGG: per (product, hour): volume, avg
                             sentiment score, % positive/neutral/negative.
  2. keyword_frequency()  -> KEYWORD_FREQ: per (day, sentiment_label): top
                             keywords + counts.

Both refresh their target table atomically: results are built into a transient
table which is then swapped in via ALTER TABLE ... SWAP WITH, so readers (the
dashboard, the anomaly job) never observe an empty or half-filled aggregate
mid-refresh (GAPS.md A6). Rows are deduplicated by review_id first, since
Snowpipe is at-least-once and a consumer restart can re-emit records
(GAPS.md D1).

Run standalone on a schedule (cron) or register as a Snowflake stored procedure
driven by a Task -- the DDL for the Task version is in schema_v2.sql.

Usage:
    python snowpark_jobs.py                 # run both jobs once
    python snowpark_jobs.py --job hourly
    python snowpark_jobs.py --job keywords
"""
from __future__ import annotations

import argparse
import logging
import sys

import config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [snowpark] %(message)s"
)
log = logging.getLogger("snowpark_jobs")


def _session():
    from snowflake.snowpark import Session

    return Session.builder.configs(config.SNOWFLAKE.snowpark_config()).create()


def _atomic_swap(session, staging_table: str, target_table: str) -> None:
    """Swap a freshly built staging table into place, then drop the old data.

    ALTER TABLE ... SWAP WITH is a metadata-only, atomic rename pair, so
    readers see either the entire previous snapshot or the entire new one --
    never the empty window that DELETE-then-append leaves open (GAPS.md A6).
    """
    session.sql(f"ALTER TABLE {staging_table} SWAP WITH {target_table}").collect()
    session.sql(f"DROP TABLE IF EXISTS {staging_table}").collect()


def _deduped_reviews(session):
    """REVIEWS_RAW with at-least-once duplicates collapsed by review_id (D1)."""
    return session.sql(
        """
        SELECT *
        FROM REVIEWS_RAW
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY review_id ORDER BY _ingested_at DESC
        ) = 1
        """
    )


def hourly_rollup(session) -> int:
    """Per product/hour sentiment rollup -> SENTIMENT_AGG (agg_type='hourly')."""
    from snowflake.snowpark import functions as F

    df = _deduped_reviews(session)
    rollup = (
        df.with_column("hour_bucket", F.date_trunc("hour", F.col("TIMESTAMP")))
        .group_by("PRODUCT_ID", "hour_bucket")
        .agg(
            F.count("*").alias("VOLUME"),
            F.round(F.avg("SENTIMENT_SCORE"), 4).alias("AVG_SENTIMENT"),
            F.sum(F.iff(F.col("SENTIMENT_LABEL") == "positive", 1, 0)).alias("POS"),
            F.sum(F.iff(F.col("SENTIMENT_LABEL") == "neutral", 1, 0)).alias("NEU"),
            F.sum(F.iff(F.col("SENTIMENT_LABEL") == "negative", 1, 0)).alias("NEG"),
        )
        .select(
            F.lit("hourly").alias("AGG_TYPE"),
            F.col("PRODUCT_ID"),
            F.col("hour_bucket").alias("BUCKET_TS"),
            F.col("VOLUME"),
            F.col("AVG_SENTIMENT"),
            F.round(F.col("POS") / F.col("VOLUME") * 100, 2).alias("PCT_POSITIVE"),
            F.round(F.col("NEU") / F.col("VOLUME") * 100, 2).alias("PCT_NEUTRAL"),
            F.round(F.col("NEG") / F.col("VOLUME") * 100, 2).alias("PCT_NEGATIVE"),
            F.current_timestamp().alias("COMPUTED_AT"),
        )
    )
    # Atomic refresh (GAPS.md A6): build the full new snapshot in a staging
    # table, carry over any non-hourly rows, then swap it in.
    staging = "SENTIMENT_AGG_STAGING"
    session.sql(f"DROP TABLE IF EXISTS {staging}").collect()
    session.sql(f"CREATE TABLE {staging} LIKE SENTIMENT_AGG").collect()
    # column_order="name" rather than the positional default: the aliases above
    # match the DDL column names, and matching by name survives a future column
    # reorder in schema_v2.sql instead of silently writing values to the wrong
    # columns.
    rollup.write.mode("append").save_as_table(staging, column_order="name")
    n = session.table(staging).count()
    # Preserve rows this job doesn't own (e.g. a future 'daily' agg_type).
    session.sql(
        f"INSERT INTO {staging} SELECT * FROM SENTIMENT_AGG WHERE agg_type != 'hourly'"
    ).collect()
    _atomic_swap(session, staging, "SENTIMENT_AGG")
    log.info("hourly_rollup wrote %d rows", n)
    return n


def keyword_frequency(session) -> int:
    """Top keywords per day per sentiment label -> KEYWORD_FREQ table."""
    from snowflake.snowpark import functions as F

    df = _deduped_reviews(session)
    # Explode the KEYWORDS array into one row per keyword (v2 enrichment column).
    exploded = (
        df.filter(F.col("KEYWORDS").is_not_null())
        .join_table_function("flatten", F.col("KEYWORDS"))
        .select(
            F.to_date(F.col("TIMESTAMP")).alias("DAY"),
            F.col("SENTIMENT_LABEL"),
            F.lower(F.col("VALUE")).cast("string").alias("KEYWORD"),
        )
        .group_by("DAY", "SENTIMENT_LABEL", "KEYWORD")
        .agg(F.count("*").alias("FREQ"))
    )
    staging = "KEYWORD_FREQ_STAGING"
    session.sql(f"DROP TABLE IF EXISTS {staging}").collect()
    session.sql(f"CREATE TABLE {staging} LIKE KEYWORD_FREQ").collect()
    exploded.write.mode("append").save_as_table(staging, column_order="name")
    # Count the staged rows rather than re-running the whole aggregation just
    # for a log line (GAPS.md A6).
    n = session.table(staging).count()
    _atomic_swap(session, staging, "KEYWORD_FREQ")
    log.info("keyword_frequency wrote %d rows", n)
    return n


def run(job: str) -> None:
    for p in config.validate_for("snowflake"):
        log.warning(p)
    session = _session()
    try:
        if job in ("all", "hourly"):
            hourly_rollup(session)
        if job in ("all", "keywords"):
            keyword_frequency(session)
    finally:
        session.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Snowpark aggregation jobs (v2)")
    parser.add_argument(
        "--job", choices=["all", "hourly", "keywords"], default="all"
    )
    args = parser.parse_args(argv)
    run(args.job)
    return 0


if __name__ == "__main__":
    sys.exit(main())
