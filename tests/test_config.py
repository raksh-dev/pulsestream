"""Tests for the typed environment helpers in config.py (GAPS.md T1)."""
from __future__ import annotations

import config


class TestEnvHelpers:
    def test_env_strips_whitespace(self, monkeypatch):
        monkeypatch.setenv("SOME_KEY", "  padded  ")
        assert config._env("SOME_KEY") == "padded"

    def test_env_returns_default_when_unset(self):
        assert config._env("DEFINITELY_NOT_SET_XYZ", "fallback") == "fallback"

    def test_env_int_parses(self, monkeypatch):
        monkeypatch.setenv("SOME_INT", "42")
        assert config._env_int("SOME_INT", 7) == 42

    def test_env_int_falls_back_on_garbage(self, monkeypatch):
        monkeypatch.setenv("SOME_INT", "not-a-number")
        assert config._env_int("SOME_INT", 7) == 7

    def test_env_float_falls_back_on_garbage(self, monkeypatch):
        monkeypatch.setenv("SOME_FLOAT", "")
        assert config._env_float("SOME_FLOAT", 1.5) == 1.5

    def test_env_bool_accepts_common_spellings(self, monkeypatch):
        for truthy in ("1", "true", "TRUE", "yes", "Y", "on"):
            monkeypatch.setenv("SOME_BOOL", truthy)
            assert config._env_bool("SOME_BOOL") is True, truthy
        for falsy in ("0", "false", "no", "off", "", "maybe"):
            monkeypatch.setenv("SOME_BOOL", falsy)
            assert config._env_bool("SOME_BOOL") is False, falsy

    def test_env_bool_default_when_unset(self):
        assert config._env_bool("DEFINITELY_NOT_SET_XYZ", True) is True

    def test_env_list_splits_and_strips(self, monkeypatch):
        monkeypatch.setenv("SOME_LIST", " a , b ,, c ")
        assert config._env_list("SOME_LIST", []) == ["a", "b", "c"]

    def test_env_list_default_when_empty(self, monkeypatch):
        monkeypatch.setenv("SOME_LIST", "")
        assert config._env_list("SOME_LIST", ["fallback"]) == ["fallback"]


class TestSnowflakeConfig:
    def test_forces_utc_session_timezone(self):
        """GAPS.md F2: the NTZ/LTZ skew fix must apply to every connection."""
        kwargs = config.SNOWFLAKE.connector_kwargs()
        assert kwargs["session_parameters"]["TIMEZONE"] == "UTC"

    def test_snowpark_config_matches_connector_kwargs(self):
        assert config.SNOWFLAKE.snowpark_config() == config.SNOWFLAKE.connector_kwargs()

    def test_password_auth_used_when_no_key_path(self, reload_config):
        cfg = reload_config(
            SNOWFLAKE_PASSWORD="hunter2", SNOWFLAKE_PRIVATE_KEY_PATH=None
        )
        kwargs = cfg.SnowflakeConfig().connector_kwargs()
        assert kwargs["password"] == "hunter2"
        assert "private_key" not in kwargs


class TestValidateFor:
    def test_snowflake_flags_missing_account(self, reload_config):
        cfg = reload_config(
            SNOWFLAKE_ACCOUNT="", SNOWFLAKE_USER="u", SNOWFLAKE_PASSWORD="p"
        )
        problems = cfg.validate_for("snowflake")
        assert any("SNOWFLAKE_ACCOUNT" in p for p in problems)

    def test_snowflake_accepts_keypair_instead_of_password(self, reload_config):
        cfg = reload_config(
            SNOWFLAKE_ACCOUNT="acct",
            SNOWFLAKE_USER="user",
            SNOWFLAKE_PASSWORD="",
            SNOWFLAKE_PRIVATE_KEY_PATH="/tmp/key.p8",
        )
        assert cfg.validate_for("snowflake") == []

    def test_kinesis_stage_actually_validates(self, reload_config):
        """GAPS.md B7: this branch previously returned [] unconditionally."""
        cfg = reload_config(LOCAL_MODE="false", KINESIS_STREAM_NAME="")
        problems = cfg.validate_for("kinesis")
        assert any("KINESIS_STREAM_NAME" in p for p in problems)

    def test_kinesis_skipped_in_local_mode(self, reload_config):
        cfg = reload_config(LOCAL_MODE="true", KINESIS_STREAM_NAME="")
        assert cfg.validate_for("kinesis") == []

    def test_s3_requires_bucket_outside_local_mode(self, reload_config):
        cfg = reload_config(LOCAL_MODE="false", S3_BUCKET="")
        assert any("S3_BUCKET" in p for p in cfg.validate_for("s3"))

    def test_unknown_stage_is_clean(self):
        assert config.validate_for("nonsense") == []
