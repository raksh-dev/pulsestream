"""
streamlit_app.py  (v1 + v2 + v3)

Single dashboard that grows with the pipeline. Sections light up as their
backing tables appear:

  v1: live % positive gauge, rolling 24h sentiment trend
  v2: LLM insight cards, keyword cloud, hourly volume bar, product drill-down
  v3: multi-product/brand comparison, anomaly alert panel, date + source filters

Queries Snowflake directly via snowflake.connector. Each section is wrapped so
a missing table (e.g. before v2 setup) shows a hint instead of crashing.

Run:
    streamlit run streamlit_app.py
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import config

st.set_page_config(page_title="Sentiment Pipeline", page_icon="📊", layout="wide")

POS_COLOR, NEU_COLOR, NEG_COLOR = "#2ca02c", "#9e9e9e", "#d62728"


# --------------------------------------------------------------------------- #
# Connection + query helpers
# --------------------------------------------------------------------------- #
@st.cache_resource(show_spinner=False)
def get_connection():
    import snowflake.connector

    return snowflake.connector.connect(**config.SNOWFLAKE.connector_kwargs())


def _run_query(sql: str, params: tuple | None) -> pd.DataFrame:
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(sql, params or ())
        cols = [c[0].lower() for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        cur.close()


@st.cache_data(ttl=60, show_spinner=False)
def query(sql: str, params: tuple | None = None) -> pd.DataFrame:
    """Run a query, transparently reconnecting if the cached connection died.

    Snowflake closes idle connections (~4h); the cached resource would then
    fail every query until the Streamlit process restarted, and the "Refresh
    data" button only clears cache_data (GAPS.md F3).
    """
    try:
        return _run_query(sql, params)
    except Exception as exc:
        if not _is_connection_error(exc):
            raise
        st.cache_resource.clear()
        return _run_query(sql, params)


def _is_connection_error(exc: Exception) -> bool:
    """True if this looks like a dead/expired connection worth one retry."""
    text = str(exc).lower()
    markers = (
        "connection is closed",
        "session no longer exists",
        "authentication token has expired",
        "connection already closed",
        "session expired",
    )
    return any(m in text for m in markers)


def safe_query(sql: str, params: tuple | None = None):
    """Return (df, error). error is non-None if the table/section isn't ready."""
    try:
        return query(sql, params), None
    except Exception as exc:  # missing table, etc.
        return None, str(exc)


# --------------------------------------------------------------------------- #
# Sidebar filters
# --------------------------------------------------------------------------- #
st.sidebar.title("📊 Sentiment Pipeline")
st.sidebar.caption("Real-time review & social sentiment")

products_df, _ = safe_query(
    "SELECT DISTINCT product_id FROM REVIEWS_RAW ORDER BY 1"
)
product_options = (
    products_df["product_id"].dropna().tolist() if products_df is not None else []
)

sources_df, _ = safe_query("SELECT DISTINCT source FROM REVIEWS_RAW ORDER BY 1")
source_options = (
    sources_df["source"].dropna().tolist() if sources_df is not None else []
)

_today = datetime.now(timezone.utc).date()
date_range = st.sidebar.date_input(
    "Date range", value=(_today - timedelta(days=1), _today)
)
selected_sources = st.sidebar.multiselect(
    "Sources", source_options, default=source_options
)
selected_product = st.sidebar.selectbox(
    "Drill-down product", ["(all)"] + product_options
)

if st.sidebar.button("🔄 Refresh data"):
    st.cache_data.clear()
    st.rerun()


def _date_clause(col: str = "timestamp") -> tuple[str, tuple]:
    if isinstance(date_range, (list, tuple)) and len(date_range) == 2:
        start, end = date_range
    else:
        start = end = date_range
    return (
        f"{col} >= %s AND {col} < DATEADD('day', 1, %s)",
        (str(start), str(end)),
    )


def _source_clause(col: str = "source") -> tuple[str, tuple]:
    """Restrict to the sidebar's selected sources (GAPS.md F1).

    Returns an always-true clause when everything (or nothing) is selected, so
    callers can concatenate unconditionally.
    """
    if not selected_sources or set(selected_sources) == set(source_options):
        return "TRUE", ()
    placeholders = ", ".join(["%s"] * len(selected_sources))
    return f"{col} IN ({placeholders})", tuple(selected_sources)


def _filters(alias: str = "") -> tuple[str, tuple]:
    """Combined date + source WHERE fragment and its bound params.

    `alias` prefixes the column names for queries that join (e.g. "r").
    """
    prefix = f"{alias}." if alias else ""
    date_sql, date_params = _date_clause(f"{prefix}timestamp")
    src_sql, src_params = _source_clause(f"{prefix}source")
    return f"({date_sql}) AND ({src_sql})", date_params + src_params


_filter_sql, _filter_params = _filters()
st.sidebar.caption(
    f"Filters apply to the KPI, trend and comparison panels · "
    f"{len(selected_sources) or len(source_options)} source(s)"
)


# --------------------------------------------------------------------------- #
# Header KPIs (v1)
# --------------------------------------------------------------------------- #
st.title("Customer Sentiment Overview")

# Pipeline freshness (GAPS.md A4/O5): a stalled consumer otherwise just makes
# the dashboard go quietly stale with nothing to indicate why.
fresh_df, fresh_err = safe_query(
    "SELECT MAX(_ingested_at) AS last_ingest FROM REVIEWS_RAW"
)
# Expected lag = micro-batch window + Snowpipe latency (~1 min), with headroom.
# Derived from config so a long MICRO_BATCH_SECONDS doesn't cause false alarms.
STALE_AFTER_MIN = (config.MICRO_BATCH_SECONDS / 60) + 10

if not fresh_err and fresh_df is not None and not fresh_df.empty:
    last_ingest = fresh_df["last_ingest"].iloc[0]
    # A NULL MAX() arrives as None or pandas NaT depending on dtype inference;
    # pd.isna covers both (a bare `is None` check misses NaT).
    if pd.isna(last_ingest):
        st.warning("⚠️ No rows in REVIEWS_RAW yet — is the pipeline running?")
    else:
        try:
            age_min = (
                datetime.now(timezone.utc).replace(tzinfo=None)
                - pd.to_datetime(last_ingest).to_pydatetime()
            ).total_seconds() / 60
        except (ValueError, TypeError):
            age_min = None
        if age_min is None:
            st.caption(f"Last ingest: {last_ingest}")
        elif age_min > STALE_AFTER_MIN:
            st.warning(
                f"⚠️ Stale data: last ingest was {age_min:.0f} min ago "
                f"({last_ingest} UTC). Check the consumer and Snowpipe."
            )
        else:
            st.caption(f"🟢 Pipeline healthy · last ingest {age_min:.0f} min ago")

kpi_df, kpi_err = safe_query(
    f"""
    SELECT
        COUNT(*) AS total,
        AVG(sentiment_score) AS avg_score,
        SUM(IFF(sentiment_label='positive',1,0)) AS pos,
        SUM(IFF(sentiment_label='negative',1,0)) AS neg
    FROM REVIEWS_RAW
    WHERE {_filter_sql}
    """,
    _filter_params,
)

if kpi_err:
    st.error(
        "Could not read REVIEWS_RAW. Check Snowflake credentials in your "
        "environment and that snowpipe_setup.sql has been run.\n\n"
        f"Details: {kpi_err}"
    )
    st.stop()

total = int(kpi_df["total"].iloc[0] or 0)
pos = int(kpi_df["pos"].iloc[0] or 0)
neg = int(kpi_df["neg"].iloc[0] or 0)
pct_pos = (pos / total * 100) if total else 0.0
avg_score = float(kpi_df["avg_score"].iloc[0] or 0.0)

c1, c2, c3 = st.columns([1.2, 1, 1])

with c1:
    gauge = go.Figure(
        go.Indicator(
            mode="gauge+number",
            value=round(pct_pos, 1),
            number={"suffix": "%"},
            title={"text": "% Positive (selected range)"},
            gauge={
                "axis": {"range": [0, 100]},
                "bar": {"color": POS_COLOR},
                "steps": [
                    {"range": [0, 40], "color": "#fde0e0"},
                    {"range": [40, 70], "color": "#fff4d6"},
                    {"range": [70, 100], "color": "#e1f3e1"},
                ],
            },
        )
    )
    gauge.update_layout(height=260, margin=dict(t=40, b=10, l=20, r=20))
    st.plotly_chart(gauge, use_container_width=True)

c2.metric("Reviews (selected range)", f"{total:,}")
c2.metric("Avg sentiment", f"{avg_score:+.3f}")
c3.metric("👍 Positive", f"{pos:,}")
c3.metric("👎 Negative", f"{neg:,}", delta=f"-{neg}" if neg else None, delta_color="inverse")

# --------------------------------------------------------------------------- #
# Rolling trend (v1)
# --------------------------------------------------------------------------- #
st.subheader("Sentiment trend — selected range")
trend_df, _ = safe_query(
    f"""
    SELECT DATE_TRUNC('hour', timestamp) AS hour,
           AVG(sentiment_score) AS avg_score,
           COUNT(*) AS volume,
           SUM(IFF(sentiment_label='positive',1,0)) AS pos,
           SUM(IFF(sentiment_label='negative',1,0)) AS neg
    FROM REVIEWS_RAW
    WHERE {_filter_sql}
    GROUP BY 1 ORDER BY 1
    """,
    _filter_params,
)
if trend_df is not None and not trend_df.empty:
    tcol, vcol = st.columns(2)
    line = px.line(
        trend_df, x="hour", y="avg_score", markers=True,
        labels={"avg_score": "Avg sentiment", "hour": ""},
    )
    line.update_traces(line_color=POS_COLOR)
    line.update_layout(height=320, margin=dict(t=20, b=10))
    tcol.plotly_chart(line, use_container_width=True)

    bar = px.bar(
        trend_df, x="hour", y="volume",
        labels={"volume": "Review volume", "hour": ""},
    )
    bar.update_traces(marker_color="#1f77b4")
    bar.update_layout(height=320, margin=dict(t=20, b=10))
    vcol.plotly_chart(bar, use_container_width=True)
else:
    st.info("No data in the selected range. Widen the filters, or start the producer and consumer.")

# --------------------------------------------------------------------------- #
# v2: LLM insight cards + keyword cloud
# --------------------------------------------------------------------------- #
st.markdown("---")
st.header("AI insights")
# Framing (GAPS.md L3, S4): these are machine-generated from a small sample of
# untrusted public text, not vetted analysis.
st.caption(
    f"⚠️ Generated by `{config.GROQ_MODEL}` from a sample of recent reviews, "
    "including untrusted public social text. Treat as a starting point for "
    "investigation, not verified fact or approved advice."
)


def _as_list(value) -> list:
    """Coerce a themes column to a list, independently per column.

    Previously a str positive_themes triggered json.loads on *both* columns, so
    a null negative_themes raised TypeError and killed the whole page — outside
    safe_query's protection (GAPS.md F5).
    """
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return [value]
        return parsed if isinstance(parsed, list) else [parsed]
    return [value]


insights_df, insights_err = safe_query(
    """
    SELECT product_id, source, review_count, summary,
           positive_themes, negative_themes, recommended_action, generated_at
    FROM INSIGHTS_LATEST
    ORDER BY generated_at DESC
    """
)
if insights_err:
    st.caption("💡 LLM insights appear here once v2 is set up (schema_v2.sql + llm_summarizer.py).")
elif insights_df is not None and not insights_df.empty:
    view = insights_df
    if selected_product != "(all)":
        view = view[view["product_id"] == selected_product]
    for _, row in view.head(6).iterrows():
        with st.expander(
            f"🧠 {row['product_id']} · {row['source']} "
            f"({int(row['review_count'])} reviews) — {row['generated_at']}",
            expanded=False,
        ):
            st.write(row["summary"])
            pcol, ncol = st.columns(2)
            pos_themes = _as_list(row["positive_themes"])
            neg_themes = _as_list(row["negative_themes"])
            pcol.markdown("**👍 Positive themes**")
            for t in pos_themes:
                pcol.markdown(f"- {t}")
            ncol.markdown("**👎 Negative themes**")
            for t in neg_themes:
                ncol.markdown(f"- {t}")
            st.markdown(
                f"**🤖 Suggested action (AI-generated, unverified):** "
                f"{row['recommended_action']}"
            )
else:
    st.caption("No insights generated yet. Run `python llm_summarizer.py`.")

# keyword cloud
kw_df, kw_err = safe_query(
    """
    SELECT sentiment_label, keyword, SUM(freq) AS freq
    FROM KEYWORD_FREQ
    GROUP BY 1, 2
    """
)
if not kw_err and kw_df is not None and not kw_df.empty:
    st.subheader("Keyword cloud by sentiment")
    label = st.radio(
        "Sentiment", ["positive", "neutral", "negative"], horizontal=True,
        key="kw_label",
    )
    subset = kw_df[kw_df["sentiment_label"] == label]
    if subset.empty:
        st.caption("No keywords for this sentiment yet.")
    else:
        try:
            from wordcloud import WordCloud

            freqs = dict(zip(subset["keyword"], subset["freq"], strict=True))
            wc = WordCloud(
                width=900, height=300, background_color="white",
                colormap="viridis",
            ).generate_from_frequencies(freqs)
            st.image(wc.to_array(), use_container_width=True)
        except Exception:
            # Fallback if wordcloud isn't installed: a horizontal bar chart.
            top = subset.sort_values("freq", ascending=False).head(20)
            fig = px.bar(top, x="freq", y="keyword", orientation="h")
            fig.update_layout(height=420, yaxis=dict(autorange="reversed"))
            st.plotly_chart(fig, use_container_width=True)

# --------------------------------------------------------------------------- #
# v3: comparison + alerts
# --------------------------------------------------------------------------- #
st.markdown("---")
st.header("Competitive comparison & alerts")

acol, bcol = st.columns([1.4, 1])

with acol:
    st.subheader("Multi-product comparison")
    # BRAND_MAP was previously created by schema_v3.sql but never used
    # (GAPS.md D5). Grouping by brand is the competitive view it was for.
    group_by_brand = st.checkbox(
        "Group by brand (uses BRAND_MAP)", value=False,
        help="Maps product_id -> brand via the BRAND_MAP view from schema_v3.sql.",
    )
    compare = st.multiselect(
        "Products to compare", product_options,
        default=product_options[: min(4, len(product_options))],
    )
    if compare:
        placeholders = ", ".join(["%s"] * len(compare))
        if group_by_brand:
            aliased_sql, aliased_params = _filters("r")
            cmp_sql = f"""
                SELECT COALESCE(b.brand, r.product_id) AS product_id,
                       DATE_TRUNC('hour', r.timestamp) AS hour,
                       AVG(r.sentiment_score) AS avg_score
                FROM REVIEWS_RAW r
                LEFT JOIN BRAND_MAP b ON b.product_id = r.product_id
                WHERE r.product_id IN ({placeholders}) AND ({aliased_sql})
                GROUP BY 1, 2 ORDER BY 2
            """
            cmp_params = tuple(compare) + aliased_params
        else:
            cmp_sql = f"""
                SELECT product_id, DATE_TRUNC('hour', timestamp) AS hour,
                       AVG(sentiment_score) AS avg_score
                FROM REVIEWS_RAW
                WHERE product_id IN ({placeholders}) AND ({_filter_sql})
                GROUP BY 1, 2 ORDER BY 2
            """
            cmp_params = tuple(compare) + _filter_params
        cmp_df, cmp_err = safe_query(cmp_sql, cmp_params)
        if cmp_err and group_by_brand:
            st.caption("Brand grouping needs the BRAND_MAP view from schema_v3.sql.")
        elif cmp_df is not None and not cmp_df.empty:
            fig = px.line(
                cmp_df, x="hour", y="avg_score", color="product_id", markers=True,
                labels={"avg_score": "Avg sentiment", "hour": ""},
            )
            fig.update_layout(height=380, margin=dict(t=20))
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.caption("No overlapping data for the selected products yet.")

with bcol:
    st.subheader("🚨 Anomaly alerts")
    alerts_df, alerts_err = safe_query(
        """
        SELECT product_id, pct_negative, baseline_mean, zscore, volume, detected_at
        FROM ALERTS_RECENT
        ORDER BY detected_at DESC
        """
    )
    if alerts_err:
        st.caption("Alerts appear here once v3 is set up (schema_v3.sql + anomaly_detection.py).")
    elif alerts_df is not None and not alerts_df.empty:
        # "ALERT" text label carries the meaning, not the red colour alone
        # (GAPS.md F6 accessibility).
        for _, a in alerts_df.head(8).iterrows():
            st.error(
                f"🚨 **ALERT — {a['product_id']}**: {a['pct_negative']:.0f}% negative "
                f"(baseline {a['baseline_mean']:.0f}%, z={a['zscore']:.1f}), "
                f"n={int(a['volume'])}\n\n_{a['detected_at']}_"
            )
    else:
        st.success("✅ OK — no anomalies in the last 48 hours.")

st.caption(
    f"Connected to {config.SNOWFLAKE.database}.{config.SNOWFLAKE.schema} · "
    f"data cached 60s · last render {datetime.now(timezone.utc):%H:%M:%S} UTC"
)
