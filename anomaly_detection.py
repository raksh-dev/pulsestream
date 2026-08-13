"""
anomaly_detection.py  (v3)

Flags products whose recent negative-sentiment rate spikes more than
ANOMALY_STD_THRESHOLD standard deviations above their own rolling average, and
writes those alerts to SENTIMENT_ALERTS.

Method (per product):
  * Use the hourly buckets in SENTIMENT_AGG over the last ANOMALY_WINDOW_HOURS.
  * Build the series of pct_negative values (require >= ANOMALY_MIN_VOLUME).
  * Compare the latest bucket against the mean + k*std of the preceding buckets.
  * If latest > mean + k*std (and enough history exists), raise an alert.

The current (in-progress) hour is excluded so we only score complete buckets --
a partial hour's pct_negative is computed on a small early sample and is noisy
(GAPS.md B9). Products whose latest bucket already has an alert row are skipped
so one ongoing spike doesn't re-alert every cycle (GAPS.md B8).

Reads/writes via Snowpark; statistics computed in pandas for clarity.

Usage:
    python anomaly_detection.py
    python anomaly_detection.py --loop --interval 600
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime, timezone

import config

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s %(levelname)s [anomaly] %(message)s"
)
log = logging.getLogger("anomaly_detection")


def _session():
    from snowflake.snowpark import Session

    return Session.builder.configs(config.SNOWFLAKE.snowpark_config()).create()


def find_anomalies(
    pdf,
    k: float,
    already_alerted: set | None = None,
    now: str | None = None,
) -> list[dict]:
    """Pure statistics pass: return alert dicts for spiking products.

    Split out from detect() so it can be unit-tested against a hand-built
    pandas frame with no Snowflake session (GAPS.md T1).

    `already_alerted` holds (product_id, bucket_ts) pairs that have an alert
    row already; those are skipped so an ongoing spike alerts once, not once
    per cycle (GAPS.md B8).
    """
    already_alerted = already_alerted or set()
    now = now or datetime.now(timezone.utc).isoformat()
    alerts: list[dict] = []

    pdf = pdf.sort_values(["PRODUCT_ID", "BUCKET_TS"])
    for product, grp in pdf.groupby("PRODUCT_ID"):
        if len(grp) < 4:  # need a few buckets to form a baseline
            continue
        history = grp.iloc[:-1]
        latest = grp.iloc[-1]
        if (product, latest["BUCKET_TS"]) in already_alerted:
            log.debug("skipping %s: bucket %s already alerted", product, latest["BUCKET_TS"])
            continue
        mean = history["PCT_NEGATIVE"].mean()
        std = history["PCT_NEGATIVE"].std(ddof=0)
        if std == 0 or std != std:  # zero variance or NaN
            continue
        threshold = mean + k * std
        if latest["PCT_NEGATIVE"] > threshold:
            zscore = (latest["PCT_NEGATIVE"] - mean) / std
            alerts.append(
                {
                    "PRODUCT_ID": product,
                    "BUCKET_TS": latest["BUCKET_TS"],
                    "PCT_NEGATIVE": round(float(latest["PCT_NEGATIVE"]), 2),
                    "BASELINE_MEAN": round(float(mean), 2),
                    "BASELINE_STD": round(float(std), 2),
                    "THRESHOLD": round(float(threshold), 2),
                    "ZSCORE": round(float(zscore), 2),
                    "VOLUME": int(latest["VOLUME"]),
                    "DETECTED_AT": now,
                }
            )
    return alerts


def _existing_alert_keys(session) -> set:
    """(product_id, bucket_ts) pairs that already have an alert (GAPS.md B8)."""
    try:
        rows = session.sql(
            """
            SELECT DISTINCT product_id, bucket_ts
            FROM SENTIMENT_ALERTS
            WHERE bucket_ts >= DATEADD('hour', ?, CURRENT_TIMESTAMP())
            """,
            params=[-config.ANOMALY_WINDOW_HOURS],
        ).collect()
        return {(r["PRODUCT_ID"], r["BUCKET_TS"]) for r in rows}
    except Exception as exc:
        # First run: the table may not exist yet. Don't block detection.
        log.warning("could not read existing alerts (%s); proceeding without dedup", exc)
        return set()


def detect(session) -> int:
    """Return the number of alerts written this run."""
    from snowflake.snowpark import functions as F

    agg = (
        session.table("SENTIMENT_AGG")
        .filter(F.col("AGG_TYPE") == "hourly")
        .filter(
            F.col("BUCKET_TS")
            >= F.dateadd("hour", F.lit(-config.ANOMALY_WINDOW_HOURS), F.current_timestamp())
        )
        # Exclude the in-progress hour: a partial bucket's pct_negative is
        # computed on a small early sample and is noisy (GAPS.md B9).
        .filter(F.col("BUCKET_TS") < F.date_trunc("hour", F.current_timestamp()))
        .filter(F.col("VOLUME") >= config.ANOMALY_MIN_VOLUME)
        .select("PRODUCT_ID", "BUCKET_TS", "PCT_NEGATIVE", "VOLUME")
    )
    pdf = agg.to_pandas()
    if pdf.empty:
        log.info("no qualifying complete buckets; nothing to score")
        return 0

    alerts = find_anomalies(
        pdf,
        k=config.ANOMALY_STD_THRESHOLD,
        already_alerted=_existing_alert_keys(session),
    )

    if not alerts:
        log.info("no anomalies detected")
        return 0

    session.create_dataframe(alerts).write.mode("append").save_as_table(
        "SENTIMENT_ALERTS"
    )
    for a in alerts:
        log.warning(
            "ALERT %s: %.1f%% negative (baseline %.1f%%, z=%.1f)",
            a["PRODUCT_ID"], a["PCT_NEGATIVE"], a["BASELINE_MEAN"], a["ZSCORE"],
        )
    log.info("wrote %d alert(s)", len(alerts))
    return len(alerts)


def run_once() -> int:
    for p in config.validate_for("snowflake"):
        log.warning(p)
    session = _session()
    try:
        return detect(session)
    finally:
        session.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Negative-sentiment anomaly job (v3)")
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--interval", type=int, default=600, help="loop seconds")
    args = parser.parse_args(argv)
    if args.loop:
        while True:
            try:
                run_once()
            except Exception as exc:
                log.exception("run failed: %s", exc)
            time.sleep(args.interval)
    else:
        run_once()
    return 0


if __name__ == "__main__":
    sys.exit(main())
