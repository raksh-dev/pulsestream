-- ===========================================================================
-- schema_v3.sql  (v3)
-- Schema extensions for real multi-source data + the anomaly alerts table.
-- Run after schema_v2.sql, in database SENTIMENT / schema PUBLIC.
-- ===========================================================================
USE DATABASE SENTIMENT;
USE SCHEMA PUBLIC;

-- ---------------------------------------------------------------------------
-- REVIEWS_RAW already declares source_type / platform / author_id / geo_region
-- in snowpipe_setup.sql (forward-compatible). These ALTERs are idempotent and
-- safe to run if you started from an older table definition.
-- ---------------------------------------------------------------------------
ALTER TABLE REVIEWS_RAW ADD COLUMN IF NOT EXISTS source_type STRING;
ALTER TABLE REVIEWS_RAW ADD COLUMN IF NOT EXISTS platform    STRING;
ALTER TABLE REVIEWS_RAW ADD COLUMN IF NOT EXISTS author_id   STRING;
ALTER TABLE REVIEWS_RAW ADD COLUMN IF NOT EXISTS geo_region  STRING;

-- ---------------------------------------------------------------------------
-- Anomaly alerts (written by anomaly_detection.py)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS SENTIMENT_ALERTS (
    product_id     STRING,
    bucket_ts      TIMESTAMP_NTZ,
    pct_negative   FLOAT,
    baseline_mean  FLOAT,
    baseline_std   FLOAT,
    threshold      FLOAT,
    zscore         FLOAT,
    volume         NUMBER,
    detected_at    TIMESTAMP_NTZ
);

-- Latest open alerts per product, for the dashboard alert panel.
CREATE OR REPLACE VIEW ALERTS_RECENT AS
SELECT *
FROM SENTIMENT_ALERTS
WHERE detected_at >= DATEADD('hour', -48, CURRENT_TIMESTAMP())
ORDER BY detected_at DESC;

-- ---------------------------------------------------------------------------
-- Optional: brand/competitor benchmarking helper view. Map product_ids to a
-- brand so the dashboard comparison view can group competitively. Edit the
-- VALUES list to match your real products.
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW BRAND_MAP AS
SELECT * FROM VALUES
    ('PROD-001', 'Acme'),
    ('PROD-002', 'Acme'),
    ('r/technology', 'Acme'),
    ('PROD-003', 'Globex'),
    ('PROD-004', 'Globex')
AS t(product_id, brand);
