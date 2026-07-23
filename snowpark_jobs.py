"""
snowpark_jobs.py  (v2)

Snowpark Python transformation jobs that turn REVIEWS_RAW into analytics-ready
aggregates. Two jobs:

  1. hourly_rollup()      -> per (product, hour): volume, avg sentiment score,
                             and % positive/neutral/negative breakdown.
  2. keyword_frequency()  -> per (day, sentiment_label): top keywords + counts.

Both write to SENTIMENT_AGG (see schema_v2.sql). Run standalone on a schedule
(cron) or register as a Snowflake stored procedure driven by a Task -- the DDL
for the Task version is in schema_v2.sql.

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


def hourly_rollup(session) -> int:
    """Per product/hour sentiment rollup -> SENTIMENT_AGG (agg_type='hourly')."""
    from snowflake.snowpark import functions as F

    df = session.table("REVIEWS_RAW")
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
    # Idempotent refresh: clear hourly rows, then append the freshly computed set.
    session.sql("DELETE FROM SENTIMENT_AGG WHERE agg_type = 'hourly'").collect()
    rollup.write.mode("append").save_as_table("SENTIMENT_AGG")
    n = rollup.count()
    log.info("hourly_rollup wrote %d rows", n)
    return n


def keyword_frequency(session) -> int:
    """Top keywords per day per sentiment label -> KEYWORD_FREQ table."""
    from snowflake.snowpark import functions as F

    df = session.table("REVIEWS_RAW")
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
    session.sql("DELETE FROM KEYWORD_FREQ").collect()
    exploded.write.mode("append").save_as_table("KEYWORD_FREQ")
    n = exploded.count()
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
