-- ===========================================================================
-- snowpipe_setup.sql  (v1)
-- Database, warehouse, REVIEWS_RAW table, S3 external stage, and a Snowpipe
-- configured for S3 -> SQS auto-ingest.
--
-- Run as a role that can create storage integrations (ACCOUNTADMIN for the
-- integration step, then SYSADMIN for the rest).
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 0. Warehouse / database / schema
-- ---------------------------------------------------------------------------
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS SENTIMENT;
CREATE SCHEMA   IF NOT EXISTS SENTIMENT.PUBLIC;

USE WAREHOUSE COMPUTE_WH;
USE DATABASE SENTIMENT;
USE SCHEMA PUBLIC;

-- ---------------------------------------------------------------------------
-- 1. Raw events table (immutable append-only landing zone)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS REVIEWS_RAW (
    review_id        STRING,
    product_id       STRING,
    source           STRING,
    text             STRING,
    star_rating      NUMBER,
    timestamp        TIMESTAMP_NTZ,
    sentiment_label  STRING,        -- positive / negative / neutral
    sentiment_score  FLOAT,         -- VADER compound score, -1..1
    processed_at     TIMESTAMP_NTZ,
    -- v2 enrichment columns (nullable until v2 is enabled)
    language         STRING,
    keywords         ARRAY,
    text_hash        STRING,
    -- v3 forward-compatible columns (populated by schema_v3.sql / connectors)
    source_type      STRING,
    platform         STRING,
    author_id        STRING,
    geo_region       STRING,
    -- ingestion metadata
    _ingested_at     TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
    _source_file     STRING
);

-- ---------------------------------------------------------------------------
-- 2. Storage integration + external stage on S3
--    Replace the ARN and bucket with your own values.
-- ---------------------------------------------------------------------------
-- Requires ACCOUNTADMIN:
CREATE STORAGE INTEGRATION IF NOT EXISTS S3_REVIEWS_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/<SNOWFLAKE_S3_ROLE>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<S3_BUCKET>/reviews/raw/');

-- After creating the integration, run `DESC INTEGRATION S3_REVIEWS_INT;`,
-- grab STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID, and add them to
-- the trust policy of <SNOWFLAKE_S3_ROLE> in AWS IAM.

CREATE FILE FORMAT IF NOT EXISTS JSON_NDJSON
  TYPE = JSON
  STRIP_OUTER_ARRAY = FALSE;   -- our files are newline-delimited JSON objects

CREATE STAGE IF NOT EXISTS REVIEWS_STAGE
  STORAGE_INTEGRATION = S3_REVIEWS_INT
  URL = 's3://<S3_BUCKET>/reviews/raw/'
  FILE_FORMAT = JSON_NDJSON;

-- ---------------------------------------------------------------------------
-- 3. Snowpipe with S3 event (SQS) auto-ingest
-- ---------------------------------------------------------------------------
CREATE PIPE IF NOT EXISTS REVIEWS_PIPE
  AUTO_INGEST = TRUE
  AS
  COPY INTO REVIEWS_RAW (
      review_id, product_id, source, text, star_rating, timestamp,
      sentiment_label, sentiment_score, processed_at,
      language, keywords, text_hash,
      source_type, platform, author_id, geo_region,
      _source_file
  )
  FROM (
      SELECT
          $1:review_id::STRING,
          $1:product_id::STRING,
          $1:source::STRING,
          $1:text::STRING,
          $1:star_rating::NUMBER,
          $1:timestamp::TIMESTAMP_NTZ,
          $1:sentiment_label::STRING,
          $1:sentiment_score::FLOAT,
          $1:processed_at::TIMESTAMP_NTZ,
          $1:language::STRING,
          $1:keywords::ARRAY,
          $1:text_hash::STRING,
          $1:source_type::STRING,
          $1:platform::STRING,
          $1:author_id::STRING,
          $1:geo_region::STRING,
          METADATA$FILENAME
      FROM @REVIEWS_STAGE
  )
  FILE_FORMAT = (FORMAT_NAME = JSON_NDJSON)
  ON_ERROR = CONTINUE;

-- ---------------------------------------------------------------------------
-- 4. Wire up the S3 -> Snowpipe notification
-- ---------------------------------------------------------------------------
-- Run `DESC PIPE REVIEWS_PIPE;` and copy the `notification_channel` value
-- (an SQS ARN). In AWS, add an S3 event notification on the bucket for
-- s3:ObjectCreated:* under prefix `reviews/raw/` targeting that SQS ARN.
-- New micro-batch files will then load automatically within ~1 minute.

-- Handy checks:
-- SELECT SYSTEM$PIPE_STATUS('REVIEWS_PIPE');
-- SELECT COUNT(*) FROM REVIEWS_RAW;
