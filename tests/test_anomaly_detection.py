"""Tests for the anomaly statistics pass (GAPS.md T1, B8).

find_anomalies() is pure pandas, so these run with no Snowflake session.
"""
from __future__ import annotations

import pandas as pd

from anomaly_detection import find_anomalies


def _frame(product: str, pct_negatives: list[float], volume: int = 100) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "PRODUCT_ID": [product] * len(pct_negatives),
            "BUCKET_TS": pd.date_range("2026-01-01", periods=len(pct_negatives), freq="h"),
            "PCT_NEGATIVE": pct_negatives,
            "VOLUME": [volume] * len(pct_negatives),
        }
    )


class TestFindAnomalies:
    def test_detects_a_clear_spike(self):
        pdf = _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0])
        alerts = find_anomalies(pdf, k=2.0)
        assert len(alerts) == 1
        assert alerts[0]["PRODUCT_ID"] == "PROD-001"
        assert alerts[0]["PCT_NEGATIVE"] == 80.0
        assert alerts[0]["ZSCORE"] > 2

    def test_stable_series_produces_no_alert(self):
        pdf = _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 10.2])
        assert find_anomalies(pdf, k=2.0) == []

    def test_requires_at_least_four_buckets(self):
        """Quiet by design for the first few hours."""
        pdf = _frame("PROD-001", [10.0, 10.0, 90.0])
        assert find_anomalies(pdf, k=2.0) == []

    def test_zero_variance_history_is_skipped(self):
        """std == 0 would make every threshold degenerate."""
        pdf = _frame("PROD-001", [10.0, 10.0, 10.0, 10.0, 50.0])
        assert find_anomalies(pdf, k=2.0) == []

    def test_higher_threshold_suppresses_marginal_spike(self):
        pdf = _frame("PROD-001", [10.0, 12.0, 9.0, 11.0, 20.0])
        assert len(find_anomalies(pdf, k=2.0)) == 1
        assert find_anomalies(pdf, k=10.0) == []

    def test_multiple_products_scored_independently(self):
        pdf = pd.concat(
            [
                _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0]),
                _frame("PROD-002", [10.0, 11.0, 9.0, 10.5, 10.1]),
            ]
        )
        alerts = find_anomalies(pdf, k=2.0)
        assert [a["PRODUCT_ID"] for a in alerts] == ["PROD-001"]

    def test_empty_frame_is_safe(self):
        empty = pd.DataFrame(
            {"PRODUCT_ID": [], "BUCKET_TS": [], "PCT_NEGATIVE": [], "VOLUME": []}
        )
        assert find_anomalies(empty, k=2.0) == []

    def test_alert_carries_the_full_payload(self):
        """These keys map 1:1 onto SENTIMENT_ALERTS columns."""
        pdf = _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0])
        alert = find_anomalies(pdf, k=2.0)[0]
        assert set(alert) == {
            "PRODUCT_ID",
            "BUCKET_TS",
            "PCT_NEGATIVE",
            "BASELINE_MEAN",
            "BASELINE_STD",
            "THRESHOLD",
            "ZSCORE",
            "VOLUME",
            "DETECTED_AT",
        }


class TestAlertDedup:
    """GAPS.md B8: one ongoing spike must alert once, not once per cycle."""

    def test_already_alerted_bucket_is_skipped(self):
        pdf = _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0])
        latest_ts = pdf["BUCKET_TS"].iloc[-1]
        alerts = find_anomalies(pdf, k=2.0, already_alerted={("PROD-001", latest_ts)})
        assert alerts == []

    def test_unrelated_prior_alert_does_not_suppress(self):
        pdf = _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0])
        stale = pdf["BUCKET_TS"].iloc[0]
        assert len(find_anomalies(pdf, k=2.0, already_alerted={("PROD-001", stale)})) == 1

    def test_other_products_alert_unaffected(self):
        pdf = pd.concat(
            [
                _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0]),
                _frame("PROD-002", [10.0, 11.0, 9.0, 10.5, 75.0]),
            ]
        )
        suppressed = ("PROD-001", pdf["BUCKET_TS"].iloc[4])
        alerts = find_anomalies(pdf, k=2.0, already_alerted={suppressed})
        assert [a["PRODUCT_ID"] for a in alerts] == ["PROD-002"]

    def test_second_run_over_same_data_is_silent(self):
        """Simulates the 10-minute loop re-scoring the same latest bucket."""
        pdf = _frame("PROD-001", [10.0, 11.0, 9.0, 10.5, 80.0])
        first = find_anomalies(pdf, k=2.0)
        assert len(first) == 1
        seen = {(a["PRODUCT_ID"], a["BUCKET_TS"]) for a in first}
        assert find_anomalies(pdf, k=2.0, already_alerted=seen) == []
