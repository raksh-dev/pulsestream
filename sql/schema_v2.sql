-- ===========================================================================
-- schema_v2.sql  (v2)
-- Aggregation + insight tables and optional Snowflake Task scheduling.
-- Run after snowpipe_setup.sql, in database SENTIMENT / schema PUBLIC.
-- ===========================================================================
USE DATABASE SENTIMENT;
USE SCHEMA PUBLIC;

-- ---------------------------------------------------------------------------
-- Aggregated sentiment (hourly rollups from snowpark_jobs.hourly_rollup)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS SENTIMENT_AGG (
    agg_type       STRING,          -- 'hourly' (room for 'daily' etc.)
    product_id     STRING,
    bucket_ts      TIMESTAMP_NTZ,
    volume         NUMBER,
    avg_sentiment  FLOAT,
    pct_positive   FLOAT,
    pct_neutral    FLOAT,
    pct_negative   FLOAT,
    computed_at    TIMESTAMP_NTZ
);

-- ---------------------------------------------------------------------------
-- Keyword frequency (from snowpark_jobs.keyword_frequency)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS KEYWORD_FREQ (
    day             DATE,
    sentiment_label STRING,
    keyword         STRING,
    freq            NUMBER
);

-- ---------------------------------------------------------------------------
-- LLM insights (one row per product/source batch run, from llm_summarizer.py)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS INSIGHTS_SUMMARY (
    batch_id            STRING,
    product_id          STRING,
    source              STRING,
    review_count        NUMBER,
    summary             STRING,
    positive_themes     ARRAY,
    negative_themes     ARRAY,
    recommended_action  STRING,
    model               STRING,
    generated_at        TIMESTAMP_NTZ
);

-- Convenience view: latest insight per product.
CREATE OR REPLACE VIEW INSIGHTS_LATEST AS
SELECT *
FROM INSIGHTS_SUMMARY
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY product_id ORDER BY generated_at DESC
) = 1;

-- ===========================================================================
-- OPTIONAL: run the Snowpark aggregations inside Snowflake as Tasks instead of
-- external cron. Register snowpark_jobs as a stored procedure first, e.g.:
--
--   CREATE OR REPLACE PROCEDURE SP_HOURLY_ROLLUP()
--     RETURNS STRING LANGUAGE PYTHON RUNTIME_VERSION = '3.11'
--     PACKAGES = ('snowflake-snowpark-python')
--     HANDLER = 'run'
--   AS $$
--   def run(session):
--       # paste hourly_rollup() body here, returning a status string
--       return 'ok'
--   $$;
--
-- Then schedule it:
-- ===========================================================================
CREATE TASK IF NOT EXISTS TASK_HOURLY_ROLLUP
  WAREHOUSE = COMPUTE_WH
  SCHEDULE = '60 MINUTE'
  AS CALL SP_HOURLY_ROLLUP();

-- Tasks are created suspended; resume to activate:
-- ALTER TASK TASK_HOURLY_ROLLUP RESUME;
