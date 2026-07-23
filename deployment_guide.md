# Deployment Guide — Streamlit in Snowflake (SiS)

`streamlit_app.py` runs anywhere Python does (`streamlit run streamlit_app.py`).
For a zero-infrastructure option, deploy it **inside Snowflake** so it shares the
warehouse's compute and needs no external host or stored credentials.

## Why SiS

- No separate web host, no credentials in the app — SiS runs as the logged-in
  Snowflake user via the active session.
- Network access to `REVIEWS_RAW` and friends is local to the account.
- Governance (roles, grants, masking) is inherited from Snowflake.

## Key difference: the connection

In SiS you don't open a `snowflake.connector` connection — you use the active
session via `get_active_session()`. Add a small shim so the same query logic
works in both environments:

```python
def get_dataframe(sql, params=None):
    try:
        from snowflake.snowpark.context import get_active_session
        session = get_active_session()            # inside SiS
        return session.sql(sql, params).to_pandas()
    except Exception:
        import snowflake.connector, pandas as pd, config
        conn = snowflake.connector.connect(**config.SNOWFLAKE.connector_kwargs())
        cur = conn.cursor(); cur.execute(sql, params or ())
        cols = [c[0].lower() for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
```

SiS uses positional bind variables a little differently than the connector, so
prefer fully-qualified table names and keep parameter use simple.

## Deploy steps

1. **Stage the file.** In a Snowflake worksheet:

   ```sql
   CREATE STAGE IF NOT EXISTS SENTIMENT.PUBLIC.APP_STAGE;
   ```

   Then upload via Snowsight (Data ▸ Stages ▸ APP_STAGE ▸ + Files) or SnowSQL:

   ```bash
   snowsql -q "PUT file://streamlit_app.py @SENTIMENT.PUBLIC.APP_STAGE OVERWRITE=TRUE AUTO_COMPRESS=FALSE"
   ```

2. **Create the Streamlit object:**

   ```sql
   CREATE STREAMLIT SENTIMENT.PUBLIC.SENTIMENT_DASHBOARD
     ROOT_LOCATION = '@SENTIMENT.PUBLIC.APP_STAGE'
     MAIN_FILE     = 'streamlit_app.py'
     QUERY_WAREHOUSE = COMPUTE_WH;
   ```

3. **Declare third-party packages.** SiS installs from the Snowflake Anaconda
   channel. In Snowsight's Streamlit editor, add via the Packages picker (or
   `environment.yml` at the stage root):

   ```yaml
   name: sf_env
   channels: [snowflake]
   dependencies:
     - streamlit
     - plotly
     - pandas
   ```

   Note: `wordcloud` may not be in the Snowflake channel — the dashboard already
   falls back to a Plotly bar chart when it's unavailable, so the keyword section
   still works.

4. **Grant usage:**

   ```sql
   GRANT USAGE ON STREAMLIT SENTIMENT.PUBLIC.SENTIMENT_DASHBOARD TO ROLE ANALYST;
   ```

5. **Open it** from Snowsight ▸ Projects ▸ Streamlit.

## Keeping the pipeline running

SiS only hosts the dashboard. The ingestion side still runs outside Snowflake:

- `producer.py` / `consumer.py` (or the v3 connectors) on a small VM/container.
- `llm_summarizer.py --loop` likewise, or trigger summaries from a Snowflake
  Task that calls an external function.
- `snowpark_jobs.py` and `anomaly_detection.py` are best run **as Snowflake
  Tasks** (see `sql/schema_v2.sql`) so they execute on-warehouse with no host.

## Cost note

The dashboard's `QUERY_WAREHOUSE` resumes on use and auto-suspends after the
idle timeout set in `snowpipe_setup.sql` (60s). Queries are cached 60s app-side
to limit warehouse wake-ups.
