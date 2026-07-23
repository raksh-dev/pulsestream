# PulseStream — Real-Time Streaming Sentiment Analysis Pipeline

Ingests product reviews and social comments, scores sentiment, enriches and
summarizes them with an LLM, and surfaces everything in a Streamlit dashboard.

Built in three shippable versions:

| Version | What it adds |
|---|---|
| **v1** | Mock data → Kinesis → VADER → S3 → Snowpipe → `REVIEWS_RAW` → dashboard (gauge + trend) |
| **v2** | Enrichment (language, keywords, dedup) + Snowpark aggregations + Groq LLM batch summaries + insight/keyword views |
| **v3** | Real Reddit/Twitter connectors + multi-source schema + anomaly detection + comparison & alert views |

```
producer → [Kinesis] → consumer (VADER + enrichment) → [S3 micro-batches]
   → [Snowpipe] → REVIEWS_RAW
        ├── snowpark_jobs → SENTIMENT_AGG / KEYWORD_FREQ
        ├── llm_summarizer (Groq) → INSIGHTS_SUMMARY
        └── anomaly_detection → SENTIMENT_ALERTS
   → streamlit_app (queries Snowflake)
```

## Layout

```
config.py            shared env-driven config (all versions)
producer.py          v1  mock generator + publisher
consumer.py          v1  Kinesis reader + VADER + S3 writer (v2 enrichment hook)
enrichment.py        v2  langdetect + KeyBERT + dedup
llm_summarizer.py    v2  Groq batch summaries → INSIGHTS_SUMMARY
snowpark_jobs.py     v2  hourly rollup + keyword frequency
anomaly_detection.py v3  negative-sentiment spike alerts
connectors/reddit.py v3  PRAW comment stream
connectors/twitter.py v3 Tweepy filtered stream
streamlit_app.py     dashboard (all versions, degrades gracefully)
sql/snowpipe_setup.sql  v1 DDL + stage + pipe
sql/schema_v2.sql       v2 tables + optional Task
sql/schema_v3.sql       v3 schema extensions + alerts
deployment_guide.md     Streamlit-in-Snowflake deployment
```

## Setup

```bash
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env          # then fill in credentials
```

## Quick start — no cloud needed (local mode)

You can exercise the generate → score → micro-batch path entirely offline:

```bash
# terminal 1
LOCAL_MODE=true python consumer.py
# terminal 2
LOCAL_MODE=true python producer.py --rate 10 --count 500
```

Enriched micro-batch JSON files land in `./.local_sink/`. To also exercise v2
enrichment locally, add `ENRICHMENT_ENABLED=true` (installs langdetect/KeyBERT).

## v1 — full pipeline

1. Create a Kinesis stream named `reviews-stream` and an S3 bucket; set both in `.env`.
2. In Snowflake, run `sql/snowpipe_setup.sql` (edit the bucket/ARN placeholders),
   then follow its comments to wire the S3→SQS event notification using the
   `notification_channel` from `DESC PIPE REVIEWS_PIPE;`.
3. Start the pipeline:
   ```bash
   python consumer.py          # reads Kinesis, writes S3 micro-batches
   python producer.py          # publishes mock reviews
   streamlit run streamlit_app.py
   ```

## v2 — enrichment, aggregation, LLM

```bash
# in Snowflake
sql/schema_v2.sql

# enable enrichment in the consumer
ENRICHMENT_ENABLED=true python consumer.py

# scheduled jobs (cron or --loop)
python snowpark_jobs.py                 # SENTIMENT_AGG + KEYWORD_FREQ
GROQ_API_KEY=... python llm_summarizer.py --loop   # INSIGHTS_SUMMARY
```

The dashboard's "AI insights" and keyword-cloud sections light up automatically.

## v3 — real sources, anomalies

```bash
# in Snowflake
sql/schema_v3.sql

# real ingestion (each publishes to the same stream the consumer reads)
python -m connectors.reddit
python -m connectors.twitter

# anomaly alerts (depends on SENTIMENT_AGG being populated by snowpark_jobs)
python anomaly_detection.py --loop
```

The dashboard's comparison and alert panels then populate. For hosting the
dashboard inside Snowflake, see `deployment_guide.md`.

## Notes & design choices

- **Batch LLM calls** (50–100 reviews every 10 min) instead of per-event — ~98%
  fewer API calls, richer context, no rate-limit gymnastics.
- **Snowpipe** decouples the consumer from the warehouse: if Snowflake is down,
  records pile up safely in S3 and load when it returns.
- **VADER** for v1 sentiment — zero cost, in-process. Swappable for a
  HuggingFace model later without adding per-event API cost.
- **Single-process consumer** is fine for the MVP; use the Kinesis Client
  Library or a Lambda event-source mapping for production throughput.
- The mock producer already emits v3 fields (`source_type`, `platform`,
  hashed `author_id`, `geo_region`) so the schema never needs a breaking change.

## What's verified vs. what needs your accounts

The Python modules are syntax-checked and self-consistent, but this repo can't
be run end-to-end without live **AWS, Snowflake, Groq, Reddit, and Twitter**
credentials. Start with local mode to validate the core logic, then layer in the
cloud services per version.
