-- ===========================================================================
-- roles.sql  (security hardening -- GAPS.md S3)
--
-- The default SNOWFLAKE_ROLE is SYSADMIN, which can create and drop databases.
-- Every job -- including the dashboard, which ships its credential to whoever
-- can reach it -- running with that role makes a single leaked credential an
-- account-level incident.
--
-- This script creates two scoped roles:
--   PULSESTREAM_RW  -- read/write on SENTIMENT.PUBLIC, for the pipeline jobs
--   PULSESTREAM_RO  -- read-only, for the dashboard
--
-- Run as ACCOUNTADMIN (or a role with CREATE ROLE), after snowpipe_setup.sql,
-- schema_v2.sql and schema_v3.sql have created the objects.
-- ===========================================================================
USE ROLE ACCOUNTADMIN;

CREATE ROLE IF NOT EXISTS PULSESTREAM_RW;
CREATE ROLE IF NOT EXISTS PULSESTREAM_RO;

-- ---------------------------------------------------------------------------
-- Warehouse: both roles need compute, neither needs to modify the warehouse.
-- ---------------------------------------------------------------------------
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE PULSESTREAM_RW;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE PULSESTREAM_RO;

-- ---------------------------------------------------------------------------
-- Database / schema visibility (USAGE only -- no CREATE DATABASE, no DROP).
-- ---------------------------------------------------------------------------
GRANT USAGE ON DATABASE SENTIMENT TO ROLE PULSESTREAM_RW;
GRANT USAGE ON DATABASE SENTIMENT TO ROLE PULSESTREAM_RO;
GRANT USAGE ON SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RW;
GRANT USAGE ON SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RO;

-- ---------------------------------------------------------------------------
-- PULSESTREAM_RW: the pipeline jobs (snowpark_jobs, llm_summarizer,
-- anomaly_detection) need to read raw data and write aggregates.
-- CREATE TABLE is required by the atomic-swap refresh in snowpark_jobs, which
-- builds a staging table and swaps it in (GAPS.md A6).
-- ---------------------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA SENTIMENT.PUBLIC
    TO ROLE PULSESTREAM_RW;
GRANT SELECT, INSERT, UPDATE, DELETE ON FUTURE TABLES IN SCHEMA SENTIMENT.PUBLIC
    TO ROLE PULSESTREAM_RW;
GRANT SELECT ON ALL VIEWS IN SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RW;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RW;
GRANT CREATE TABLE ON SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RW;

-- ---------------------------------------------------------------------------
-- PULSESTREAM_RO: the dashboard only ever reads.
-- ---------------------------------------------------------------------------
GRANT SELECT ON ALL TABLES IN SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RO;
GRANT SELECT ON FUTURE TABLES IN SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RO;
GRANT SELECT ON ALL VIEWS IN SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RO;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA SENTIMENT.PUBLIC TO ROLE PULSESTREAM_RO;

-- ---------------------------------------------------------------------------
-- Assign to your users. Replace the placeholders.
-- Prefer a separate service user per role, and key-pair auth over passwords
-- (set SNOWFLAKE_PRIVATE_KEY_PATH in .env -- see config.SnowflakeConfig).
-- ---------------------------------------------------------------------------
-- GRANT ROLE PULSESTREAM_RW TO USER <PIPELINE_SERVICE_USER>;
-- GRANT ROLE PULSESTREAM_RO TO USER <DASHBOARD_SERVICE_USER>;

-- Then set SNOWFLAKE_ROLE=PULSESTREAM_RW (jobs) / PULSESTREAM_RO (dashboard)
-- in the corresponding .env files.

-- ---------------------------------------------------------------------------
-- Snowpipe monitoring (GAPS.md S6): the pipe loads with ON_ERROR = CONTINUE,
-- so malformed rows are dropped silently and you cannot distinguish data loss
-- from low traffic. Run these periodically (or wire them into an alert).
-- ---------------------------------------------------------------------------
-- Pipe health + any pending/failed files:
--   SELECT SYSTEM$PIPE_STATUS('REVIEWS_PIPE');
--
-- Files loaded in the last day, with error counts -- a non-zero
-- error_count/first_error is the signal that rows were silently skipped:
--   SELECT file_name, status, row_count, row_parsed,
--          error_count, first_error_message, last_load_time
--   FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
--       TABLE_NAME => 'REVIEWS_RAW',
--       START_TIME => DATEADD('day', -1, CURRENT_TIMESTAMP())))
--   WHERE error_count > 0 OR status != 'LOADED'
--   ORDER BY last_load_time DESC;
--
-- Ingestion freshness -- the same signal the dashboard's freshness banner uses:
--   SELECT MAX(_ingested_at) AS last_ingest,
--          TIMESTAMPDIFF('minute', MAX(_ingested_at),
--                        CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
--              AS minutes_stale
--   FROM REVIEWS_RAW;
