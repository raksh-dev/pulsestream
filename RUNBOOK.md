# PulseStream — Runbook

Step-by-step instructions to run the pipeline, version by version. Each version
builds on the previous one, so run them in order. Commands assume macOS/Linux
bash; see the **Windows note** at the bottom.

> **Two rules that prevent most problems**
> 1. **Start the consumer before the producer.** Both read from "now," so any
>    records published before the consumer is listening are missed.
> 2. **Respect data dependencies.** The v2 LLM/Snowpark jobs need `REVIEWS_RAW`
>    to have rows first; v3 anomaly detection needs a few hours of hourly
>    rollups before it has a baseline.

All settings are read from `.env` (loaded automatically). You can also override
any single value inline in bash, e.g. `LOCAL_MODE=true python producer.py`.

---

## Phase 0 — One-time setup (do this once)

```bash
cd pulsestream
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Leave `.env` mostly blank for now — Version 1 local mode needs nothing in it.

---

## Version 1 — Batch MVP

### Path A — Local mode (no cloud accounts, ~2 minutes)

Use this first to confirm the core logic works. It swaps Kinesis/S3 for
on-disk files.

1. In `.env`, set:
   ```
   LOCAL_MODE=true
   ```
2. **Terminal 1 — start the consumer** (it waits for the stream file):
   ```bash
   source .venv/bin/activate
   python consumer.py
   ```
3. **Terminal 2 — start the producer:**
   ```bash
   source .venv/bin/activate
   python producer.py --rate 10 --count 500
   ```
4. Watch Terminal 1 log `processed N records` and `flushed N records`.
5. Inspect the output — enriched, VADER-scored micro-batches:
   ```bash
   ls -la .local_sink/
   cat .local_sink/* | head -3 | python -m json.tool
   ```

You now have the full generate → score → micro-batch path working. Stop both
with `Ctrl-C`. (The dashboard needs Snowflake, so continue to Path B for the
live UI.)

### Path B — Full cloud (Kinesis + S3 + Snowflake + dashboard)

**1. AWS setup**
- Create a Kinesis data stream named `reviews-stream` (1 shard is fine).
- Create an S3 bucket, e.g. `s3://my-pulsestream-bucket`.
- Ensure your shell has AWS credentials (`aws configure`, env vars, or an IAM
  role) with Kinesis + S3 access.

**2. Snowflake setup**
- Open `sql/snowpipe_setup.sql`. Replace the placeholders:
  `<ACCOUNT_ID>`, `<SNOWFLAKE_S3_ROLE>`, `<S3_BUCKET>`.
- Run it in a Snowflake worksheet (the storage-integration step needs
  `ACCOUNTADMIN`; the rest can be `SYSADMIN`).
- Run `DESC INTEGRATION S3_REVIEWS_INT;`, copy `STORAGE_AWS_IAM_USER_ARN` and
  `STORAGE_AWS_EXTERNAL_ID`, and add them to the trust policy of your S3 IAM
  role in AWS.
- Run `DESC PIPE REVIEWS_PIPE;`, copy the `notification_channel` (an SQS ARN).
  In AWS, add an S3 event notification on the bucket for `s3:ObjectCreated:*`
  under prefix `reviews/raw/` targeting that SQS ARN.

**3. Fill in `.env`**
```
LOCAL_MODE=false
AWS_REGION=us-east-1
KINESIS_STREAM_NAME=reviews-stream
S3_BUCKET=my-pulsestream-bucket
SNOWFLAKE_ACCOUNT=xy12345.us-east-1
SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=SENTIMENT
SNOWFLAKE_SCHEMA=PUBLIC
```

**4. Run the pipeline** (three terminals, each with the venv activated):
```bash
# Terminal 1 — consumer (start first)
python consumer.py

# Terminal 2 — producer
python producer.py --rate 10

# Terminal 3 — dashboard
streamlit run streamlit_app.py
```

**5. Verify**
- In Snowflake: `SELECT COUNT(*) FROM REVIEWS_RAW;` (allow ~1 min for Snowpipe).
- Check pipe health: `SELECT SYSTEM$PIPE_STATUS('REVIEWS_PIPE');`
- In the browser (usually http://localhost:8501): the **% Positive gauge** and
  the **24-hour trend** should populate.

Leave the producer/consumer running and continue to Version 2.

---

## Version 2 — Enrichment + Snowpark + LLM

**1. Create the v2 tables** — run `sql/schema_v2.sql` in Snowflake.

**2. Get a Groq API key** (free at https://console.groq.com) and add to `.env`:
```
GROQ_API_KEY=gsk_...
GROQ_MODEL=llama-3.1-8b-instant
ENRICHMENT_ENABLED=true
```

**3. Restart the consumer with enrichment on.** Stop the v1 consumer
(`Ctrl-C`), then:
```bash
python consumer.py
```
First run downloads the KeyBERT embedding model — give it a minute. New records
now carry `language`, `keywords`, and `text_hash` (duplicates are dropped).

**4. Run the Snowpark aggregations** (populates `SENTIMENT_AGG` and, because
enrichment is on, `KEYWORD_FREQ`):
```bash
python snowpark_jobs.py
```

**5. Run the LLM summarizer** (populates `INSIGHTS_SUMMARY`):
```bash
python llm_summarizer.py          # one batch now, to see output fast
python llm_summarizer.py --loop   # then leave running on a 10-min cadence
```

**6. Verify** — refresh the dashboard:
- The **AI insights** section shows summary cards (themes + recommended action).
- The **Keyword cloud** appears (toggle positive/neutral/negative).
- Quick checks: `SELECT * FROM INSIGHTS_LATEST;` and
  `SELECT COUNT(*) FROM SENTIMENT_AGG;`

**7. Schedule the recurring jobs.** For ongoing operation, run the aggregation
on a schedule. Either cron:
```bash
# every 30 min
*/30 * * * * cd /path/to/pulsestream && .venv/bin/python snowpark_jobs.py
```
…or use the in-Snowflake Task in `sql/schema_v2.sql` (register the stored
procedure, then `ALTER TASK TASK_HOURLY_ROLLUP RESUME;`). Keep
`llm_summarizer.py --loop` running, or wrap it in its own cron/service.

---

## Version 3 — Real sources + anomaly detection

**1. Create the v3 schema** — run `sql/schema_v3.sql` in Snowflake (adds
multi-source columns and `SENTIMENT_ALERTS`; edit the `BRAND_MAP` view to match
your real products).

**2. Reddit connector**
- Create a Reddit "script" app at https://www.reddit.com/prefs/apps.
- Add to `.env`:
  ```
  REDDIT_CLIENT_ID=...
  REDDIT_CLIENT_SECRET=...
  REDDIT_USER_AGENT=pulsestream/1.0
  REDDIT_SUBREDDITS=technology,gadgets
  ```
- Run it (publishes into the same stream the consumer already reads):
  ```bash
  python -m connectors.reddit
  ```

**3. Twitter/X connector**
- Create a developer project with v2 access; get a Bearer Token.
- Add to `.env`:
  ```
  TWITTER_BEARER_TOKEN=...
  TWITTER_KEYWORDS=acme widget,acme app
  ```
- Run it:
  ```bash
  python -m connectors.twitter
  ```

> Keep the **v1 consumer running** the whole time — the connectors are just
> additional producers feeding the same pipeline. You can run the mock
> `producer.py` alongside them or stop it.

**4. Anomaly detection.** This reads the hourly rollups, so make sure
`snowpark_jobs.py` has been running (step 4/7 of v2). Then:
```bash
python anomaly_detection.py          # one pass
python anomaly_detection.py --loop   # then leave running every 10 min
```
> Alerts only fire once a product has **≥4 hourly buckets** of history and the
> latest hour exceeds mean + 2σ negative sentiment. Expect nothing for the first
> few hours. To demo sooner, lower `ANOMALY_STD_THRESHOLD` and
> `ANOMALY_MIN_VOLUME` in `.env`.

**5. Verify** — refresh the dashboard:
- **Multi-product comparison** plots sentiment for several products side by side.
- The **Anomaly alerts** panel lists flagged products (or "No anomalies").
- Check: `SELECT * FROM ALERTS_RECENT;`

**6. Optional — host the dashboard inside Snowflake (SiS).** Follow
`deployment_guide.md` to deploy `streamlit_app.py` as a Streamlit-in-Snowflake
object so you don't need an external host.

---

## What's running at steady state (all versions)

| Process | Command | Notes |
|---|---|---|
| Consumer | `python consumer.py` | always on, `ENRICHMENT_ENABLED=true` for v2+ |
| Mock producer | `python producer.py` | optional once real connectors run |
| Reddit | `python -m connectors.reddit` | v3 |
| Twitter | `python -m connectors.twitter` | v3 |
| Aggregations | `python snowpark_jobs.py` | cron / Snowflake Task |
| LLM summaries | `python llm_summarizer.py --loop` | every 10 min |
| Anomaly job | `python anomaly_detection.py --loop` | every 10 min |
| Dashboard | `streamlit run streamlit_app.py` | or SiS |

---

## Windows note

- Activate the venv with `.venv\Scripts\activate`.
- Inline env-var syntax (`LOCAL_MODE=true python ...`) is bash-only. On Windows,
  set values in `.env` instead, or use PowerShell:
  `$env:LOCAL_MODE="true"; python producer.py`.

## Troubleshooting

- **Dashboard says "Could not read REVIEWS_RAW"** — Snowflake creds in `.env` are
  wrong/missing, or `snowpipe_setup.sql` hasn't run.
- **No rows in `REVIEWS_RAW` despite producing** — Snowpipe notification not
  wired; re-check the SQS ARN from `DESC PIPE` and the S3 event notification.
  Inspect with `SELECT SYSTEM$PIPE_STATUS('REVIEWS_PIPE');`.
- **Consumer sees nothing** — it was started after the producer; restart the
  consumer first, then the producer.
- **Keyword cloud empty** — `KEYWORD_FREQ` only fills when the consumer ran with
  `ENRICHMENT_ENABLED=true` and `snowpark_jobs.py` has run since.
- **Groq error about the model** — model IDs change; verify the current ID at
  https://console.groq.com/docs/models and update `GROQ_MODEL`.
