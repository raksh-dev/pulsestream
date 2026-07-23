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

from datetime import datetime, timedelta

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


@st.cache_data(ttl=60, show_spinner=False)
def query(sql: str, params: tuple | None = None) -> pd.DataFrame:
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(sql, params or ())
        cols = [c[0].lower() for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        cur.close()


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

date_range = st.sidebar.date_input(
    "Date range",
    value=(datetime.utcnow().date() - timedelta(days=1), datetime.utcnow().date()),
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


# --------------------------------------------------------------------------- #
# Header KPIs (v1)
# --------------------------------------------------------------------------- #
st.title("Customer Sentiment Overview")

kpi_df, kpi_err = safe_query(
    """
    SELECT
        COUNT(*) AS total,
        AVG(sentiment_score) AS avg_score,
        SUM(IFF(sentiment_label='positive',1,0)) AS pos,
        SUM(IFF(sentiment_label='negative',1,0)) AS neg
    FROM REVIEWS_RAW
    WHERE timestamp >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
    """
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
            title={"text": "% Positive (last hour)"},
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

c2.metric("Reviews (last hour)", f"{total:,}")
c2.metric("Avg sentiment", f"{avg_score:+.3f}")
c3.metric("Positive", f"{pos:,}")
c3.metric("Negative", f"{neg:,}", delta=f"-{neg}" if neg else None, delta_color="inverse")

# --------------------------------------------------------------------------- #
# Rolling trend (v1)
# --------------------------------------------------------------------------- #
st.subheader("Sentiment trend — last 24 hours")
trend_df, _ = safe_query(
    """
    SELECT DATE_TRUNC('hour', timestamp) AS hour,
           AVG(sentiment_score) AS avg_score,
           COUNT(*) AS volume,
           SUM(IFF(sentiment_label='positive',1,0)) AS pos,
           SUM(IFF(sentiment_label='negative',1,0)) AS neg
    FROM REVIEWS_RAW
    WHERE timestamp >= DATEADD('hour', -24, CURRENT_TIMESTAMP())
    GROUP BY 1 ORDER BY 1
    """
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
    st.info("No data in the last 24h yet. Start the producer and consumer.")

# --------------------------------------------------------------------------- #
# v2: LLM insight cards + keyword cloud
# --------------------------------------------------------------------------- #
st.markdown("---")
st.header("AI insights")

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
            pos_themes = row["positive_themes"] or []
            neg_themes = row["negative_themes"] or []
            if isinstance(pos_themes, str):
                import json
                pos_themes, neg_themes = json.loads(pos_themes), json.loads(neg_themes)
            pcol.markdown("**👍 Positive themes**")
            for t in pos_themes:
                pcol.markdown(f"- {t}")
            ncol.markdown("**👎 Negative themes**")
            for t in neg_themes:
                ncol.markdown(f"- {t}")
            st.markdown(f"**✅ Recommended action:** {row['recommended_action']}")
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

            freqs = dict(zip(subset["keyword"], subset["freq"]))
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
    compare = st.multiselect(
        "Products to compare", product_options,
        default=product_options[: min(4, len(product_options))],
    )
    if compare:
        placeholders = ", ".join(["%s"] * len(compare))
        cmp_df, _ = safe_query(
            f"""
            SELECT product_id, DATE_TRUNC('hour', timestamp) AS hour,
                   AVG(sentiment_score) AS avg_score
            FROM REVIEWS_RAW
            WHERE product_id IN ({placeholders})
              AND timestamp >= DATEADD('hour', -48, CURRENT_TIMESTAMP())
            GROUP BY 1, 2 ORDER BY 2
            """,
            tuple(compare),
        )
        if cmp_df is not None and not cmp_df.empty:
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
        for _, a in alerts_df.head(8).iterrows():
            st.error(
                f"**{a['product_id']}** — {a['pct_negative']:.0f}% negative "
                f"(baseline {a['baseline_mean']:.0f}%, z={a['zscore']:.1f}), "
                f"n={int(a['volume'])}\n\n_{a['detected_at']}_"
            )
    else:
        st.success("No anomalies in the last 48 hours.")

st.caption(
    f"Connected to {config.SNOWFLAKE.database}.{config.SNOWFLAKE.schema} · "
    f"data cached 60s · last render {datetime.utcnow():%H:%M:%S} UTC"
)
