"""
llm_summarizer.py  (v2)

Batch LLM summarization job. Designed to run every ~10 minutes (cron, a
scheduler, or wrapped as a Snowflake Task -- see schema_v2.sql).

Flow:
  1. Pull the last LLM_LOOKBACK_MINUTES of rows from REVIEWS_RAW.
  2. Group by (product_id, source).
  3. For each group, send a batch of up to LLM_BATCH_SIZE reviews to Groq with a
     structured prompt requesting JSON: summary, top positive/negative themes,
     and a recommended action.
  4. Write one row per group to INSIGHTS_SUMMARY.

Batching (50-100 reviews/call every 10 min) keeps API usage ~98% below a
per-event approach and gives the model enough context for good summaries.

Usage:
    python llm_summarizer.py                 # one batch run
    python llm_summarizer.py --loop          # run forever on a 10-min cadence
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone

import config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [llm] %(message)s"
)
log = logging.getLogger("llm_summarizer")

SYSTEM_PROMPT = (
    "You are a product analyst. You read batches of customer reviews and return "
    "a concise, structured analysis. Respond with a single JSON object only -- "
    "no markdown, no commentary outside the JSON."
)

USER_TEMPLATE = """Analyze the following {n} customer reviews for product {product} (source: {source}).

Reviews:
{reviews}

Return a JSON object with EXACTLY these keys:
{{
  "summary": "one paragraph (2-4 sentences) overview of overall sentiment and what customers are saying",
  "positive_themes": ["up to 3 short phrases describing what customers like"],
  "negative_themes": ["up to 3 short phrases describing complaints or issues"],
  "recommended_action": "one concrete, specific action the product team should take"
}}"""


def _fetch_recent(conn) -> list[dict]:
    """Pull recent reviews grouped-ready from REVIEWS_RAW."""
    cur = conn.cursor()
    cur.execute(
        """
        SELECT product_id, source, text, sentiment_label, star_rating
        FROM REVIEWS_RAW
        WHERE timestamp >= DATEADD('minute', %s, CURRENT_TIMESTAMP())
        ORDER BY product_id, source
        """,
        (-config.LLM_LOOKBACK_MINUTES,),
    )
    cols = [c[0].lower() for c in cur.description]
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    cur.close()
    return rows


def _group(rows: list[dict]) -> dict[tuple[str, str], list[dict]]:
    groups: dict[tuple[str, str], list[dict]] = {}
    for r in rows:
        key = (r["product_id"], r["source"])
        groups.setdefault(key, []).append(r)
    return groups


def _call_groq(client, product: str, source: str, reviews: list[dict]) -> dict:
    sample = reviews[: config.LLM_BATCH_SIZE]
    review_block = "\n".join(
        f"- ({r['sentiment_label']}, {r['star_rating']}*) {r['text']}" for r in sample
    )
    user = USER_TEMPLATE.format(
        n=len(sample), product=product, source=source, reviews=review_block
    )
    resp = client.chat.completions.create(
        model=config.GROQ_MODEL,
        max_tokens=config.LLM_MAX_TOKENS,
        temperature=0.3,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user},
        ],
    )
    content = resp.choices[0].message.content
    try:
        return json.loads(content)
    except json.JSONDecodeError:
        log.warning("non-JSON response for %s/%s; storing raw", product, source)
        return {
            "summary": content[:1000],
            "positive_themes": [],
            "negative_themes": [],
            "recommended_action": "",
        }


def _write_insight(conn, product: str, source: str, n: int, insight: dict) -> None:
    conn.cursor().execute(
        """
        INSERT INTO INSIGHTS_SUMMARY
            (batch_id, product_id, source, review_count, summary,
             positive_themes, negative_themes, recommended_action,
             model, generated_at)
        SELECT %s, %s, %s, %s, %s,
               PARSE_JSON(%s), PARSE_JSON(%s), %s, %s, %s
        """,
        (
            f"{product}|{source}|{datetime.now(timezone.utc):%Y%m%dT%H%M%S}",
            product,
            source,
            n,
            insight.get("summary", ""),
            json.dumps(insight.get("positive_themes", [])),
            json.dumps(insight.get("negative_themes", [])),
            insight.get("recommended_action", ""),
            config.GROQ_MODEL,
            datetime.now(timezone.utc).isoformat(),
        ),
    )


def run_once() -> int:
    for p in config.validate_for("groq") + config.validate_for("snowflake"):
        log.warning(p)

    import snowflake.connector
    from groq import Groq

    client = Groq(api_key=config.GROQ_API_KEY)
    conn = snowflake.connector.connect(**config.SNOWFLAKE.connector_kwargs())
    written = 0
    try:
        rows = _fetch_recent(conn)
        groups = _group(rows)
        log.info("%d reviews across %d product/source groups", len(rows), len(groups))
        for (product, source), grp in groups.items():
            if len(grp) < 3:  # not enough signal to summarize
                continue
            insight = _call_groq(client, product, source, grp)
            _write_insight(conn, product, source, len(grp), insight)
            written += 1
            log.info("wrote insight for %s/%s (%d reviews)", product, source, len(grp))
        conn.commit()
    finally:
        conn.close()
    log.info("batch complete: %d insights written", written)
    return written


def run_loop() -> None:
    interval = config.LLM_LOOKBACK_MINUTES * 60
    while True:
        try:
            run_once()
        except Exception as exc:  # keep the loop alive
            log.exception("batch failed: %s", exc)
        log.info("sleeping %ds until next batch", interval)
        time.sleep(interval)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="LLM batch summarizer (v2)")
    parser.add_argument("--loop", action="store_true", help="run continuously")
    args = parser.parse_args(argv)
    if args.loop:
        run_loop()
    else:
        run_once()
    return 0


if __name__ == "__main__":
    sys.exit(main())
