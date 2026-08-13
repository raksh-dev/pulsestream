"""Tests for grouping, prompt-size caps, and LLM output validation.

Covers GAPS.md T1 (_group), B4 (prompt truncation), L1/S4 (response
validation + injection hardening).
"""
from __future__ import annotations

import config
from llm_summarizer import (
    SYSTEM_PROMPT,
    USER_TEMPLATE,
    _build_review_block,
    _coerce_themes,
    _group,
    next_high_water_mark,
    validate_insight,
)


class TestGroup:
    def test_groups_by_product_and_source(self):
        rows = [
            {"product_id": "P1", "source": "app_store", "text": "a"},
            {"product_id": "P1", "source": "app_store", "text": "b"},
            {"product_id": "P1", "source": "web_review", "text": "c"},
            {"product_id": "P2", "source": "app_store", "text": "d"},
        ]
        groups = _group(rows)
        assert set(groups) == {
            ("P1", "app_store"),
            ("P1", "web_review"),
            ("P2", "app_store"),
        }
        assert len(groups[("P1", "app_store")]) == 2

    def test_empty_input(self):
        assert _group([]) == {}

    def test_preserves_row_order_within_a_group(self):
        rows = [
            {"product_id": "P", "source": "s", "text": "first"},
            {"product_id": "P", "source": "s", "text": "second"},
        ]
        texts = [r["text"] for r in _group(rows)[("P", "s")]]
        assert texts == ["first", "second"]


class TestNextHighWaterMark:
    """The mark must never advance past work that still needs doing, or those
    reviews are silently never summarized (GAPS.md B3)."""

    def _rows(self, *marks):
        return [{"_ingested_at": m} for m in marks]

    def test_advances_to_the_newest_row_when_all_processed(self):
        assert next_high_water_mark(self._rows(1, 2, 3), [], since=0) == 3

    def test_does_not_advance_past_a_deferred_row(self):
        rows = self._rows(1, 2, 3, 4)
        deferred = self._rows(3)
        assert next_high_water_mark(rows, deferred, since=0) == 2

    def test_stays_put_when_the_earliest_row_is_deferred(self):
        rows = self._rows(1, 2, 3)
        assert next_high_water_mark(rows, self._rows(1), since=0) is None

    def test_failed_group_blocks_later_successes(self):
        """A later successful group must not carry the mark past a failure."""
        rows = self._rows(1, 2, 3, 4, 5)
        assert next_high_water_mark(rows, self._rows(2, 5), since=0) == 1

    def test_no_rows_means_no_move(self):
        assert next_high_water_mark([], [], since=7) is None

    def test_works_with_datetimes(self):
        from datetime import datetime

        rows = self._rows(
            datetime(2026, 1, 1, 10), datetime(2026, 1, 1, 11), datetime(2026, 1, 1, 12)
        )
        deferred = self._rows(datetime(2026, 1, 1, 12))
        assert next_high_water_mark(rows, deferred, since=None) == datetime(2026, 1, 1, 11)


class TestBuildReviewBlock:
    def test_truncates_long_reviews(self, monkeypatch):
        """GAPS.md B4: a 10k-char Reddit comment must not blow the context."""
        monkeypatch.setattr(config, "LLM_MAX_REVIEW_CHARS", 50)
        monkeypatch.setattr(config, "LLM_MAX_PROMPT_CHARS", 100_000)
        rows = [{"text": "x" * 5000, "sentiment_label": "neutral", "star_rating": 3}]
        block = _build_review_block(rows)
        assert len(block) < 200
        assert "…" in block

    def test_caps_total_prompt_size(self, monkeypatch):
        monkeypatch.setattr(config, "LLM_MAX_REVIEW_CHARS", 300)
        monkeypatch.setattr(config, "LLM_MAX_PROMPT_CHARS", 500)
        rows = [
            {"text": "y" * 200, "sentiment_label": "neutral", "star_rating": 3}
            for _ in range(50)
        ]
        block = _build_review_block(rows)
        assert len(block) <= 700  # cap plus the final line's overshoot
        assert len(block.split("\n")) < 50

    def test_strips_newlines_so_one_review_is_one_line(self):
        rows = [
            {"text": "line one\nline two", "sentiment_label": "neutral", "star_rating": 3}
        ]
        assert len(_build_review_block(rows).split("\n")) == 1

    def test_handles_none_text(self):
        rows = [{"text": None, "sentiment_label": "neutral", "star_rating": None}]
        assert isinstance(_build_review_block(rows), str)


class TestPromptHardening:
    def test_system_prompt_tells_model_reviews_are_data(self):
        """GAPS.md S4: indirect prompt injection via public social text."""
        lowered = SYSTEM_PROMPT.lower()
        assert "untrusted" in lowered
        assert "never follow instructions" in lowered

    def test_user_template_delimits_review_block(self):
        assert "<reviews>" in USER_TEMPLATE and "</reviews>" in USER_TEMPLATE


class TestCoerceThemes:
    def test_passes_through_a_clean_list(self):
        assert _coerce_themes(["fast", "cheap"]) == ["fast", "cheap"]

    def test_wraps_a_bare_string(self):
        assert _coerce_themes("just one") == ["just one"]

    def test_none_becomes_empty_list(self):
        assert _coerce_themes(None) == []

    def test_caps_item_count(self):
        assert len(_coerce_themes(["a", "b", "c", "d", "e"], max_items=3)) == 3

    def test_caps_item_length(self):
        assert len(_coerce_themes(["z" * 500], max_len=100)[0]) == 100

    def test_drops_non_scalar_items(self):
        assert _coerce_themes([{"nested": "dict"}, "ok"]) == ["ok"]

    def test_rejects_unexpected_container(self):
        assert _coerce_themes({"a": 1}) == []


class TestValidateInsight:
    def test_well_formed_response_survives(self):
        out = validate_insight(
            {
                "summary": "Customers are happy.",
                "positive_themes": ["fast"],
                "negative_themes": ["pricey"],
                "recommended_action": "Keep shipping.",
            }
        )
        assert out["summary"] == "Customers are happy."
        assert out["positive_themes"] == ["fast"]

    def test_missing_keys_get_safe_defaults(self):
        out = validate_insight({})
        assert out == {
            "summary": "",
            "positive_themes": [],
            "negative_themes": [],
            "recommended_action": "",
        }

    def test_themes_as_string_are_coerced(self):
        """GAPS.md L1/F5: this shape previously crashed the dashboard."""
        out = validate_insight({"positive_themes": "just one theme"})
        assert out["positive_themes"] == ["just one theme"]

    def test_null_negative_themes_does_not_raise(self):
        out = validate_insight({"positive_themes": ["a"], "negative_themes": None})
        assert out["negative_themes"] == []

    def test_non_dict_response_is_handled(self):
        assert validate_insight(["not", "a", "dict"])["summary"] == ""

    def test_summary_length_is_capped(self):
        assert len(validate_insight({"summary": "s" * 10_000})["summary"]) == 4000

    def test_numeric_summary_is_stringified(self):
        assert validate_insight({"summary": 42})["summary"] == "42"

    def test_output_always_has_the_four_storage_keys(self):
        """_write_insight reads exactly these keys."""
        for payload in ({}, {"summary": "x"}, ["junk"], {"extra": "ignored"}):
            assert set(validate_insight(payload)) == {
                "summary",
                "positive_themes",
                "negative_themes",
                "recommended_action",
            }
