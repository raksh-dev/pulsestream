"""
Central configuration for the streaming sentiment pipeline.

Every value is read from the environment (see .env.example). Nothing here makes
a network call; importing this module is always cheap and safe.

Used across v1, v2 and v3. Each setting documents the version that introduced it.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field

try:
    # Optional: load a local .env file if python-dotenv is installed.
    from dotenv import load_dotenv

    load_dotenv()
except Exception:  # pragma: no cover - dotenv is optional
    pass


def _env(key: str, default: str | None = None) -> str | None:
    val = os.getenv(key, default)
    return val.strip() if isinstance(val, str) else val


def _env_int(key: str, default: int) -> int:
    try:
        return int(os.getenv(key, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, str(default)))
    except (TypeError, ValueError):
        return default


def _env_bool(key: str, default: bool = False) -> bool:
    raw = os.getenv(key)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


def _env_list(key: str, default: list[str]) -> list[str]:
    raw = os.getenv(key)
    if not raw:
        return default
    return [item.strip() for item in raw.split(",") if item.strip()]


# --------------------------------------------------------------------------- #
# Run mode (v1)
# --------------------------------------------------------------------------- #
# LOCAL_MODE swaps the cloud bus (Kinesis) for an on-disk JSONL "stream" so the
# producer/consumer/sentiment path can be exercised without any AWS account.
# The dashboard still needs Snowflake unless you point it at the local sink.
LOCAL_MODE: bool = _env_bool("LOCAL_MODE", False)
LOCAL_STREAM_PATH: str = _env("LOCAL_STREAM_PATH", "./.local_stream.jsonl")
LOCAL_SINK_DIR: str = _env("LOCAL_SINK_DIR", "./.local_sink")


# --------------------------------------------------------------------------- #
# AWS / Kinesis / S3 (v1, multi-shard in v3)
# --------------------------------------------------------------------------- #
AWS_REGION: str = _env("AWS_REGION", "us-east-1")
KINESIS_STREAM_NAME: str = _env("KINESIS_STREAM_NAME", "reviews-stream")
KINESIS_SHARD_COUNT: int = _env_int("KINESIS_SHARD_COUNT", 1)

S3_BUCKET: str = _env("S3_BUCKET", "")
S3_PREFIX: str = _env("S3_PREFIX", "reviews/raw")

# Producer throughput (v1)
PRODUCE_RATE_PER_SEC: float = _env_float("PRODUCE_RATE_PER_SEC", 10.0)

# Consumer micro-batching (v1). Flush whenever either threshold is hit.
MICRO_BATCH_SECONDS: int = _env_int("MICRO_BATCH_SECONDS", 300)  # 5 minutes
MICRO_BATCH_MAX_RECORDS: int = _env_int("MICRO_BATCH_MAX_RECORDS", 500)


# --------------------------------------------------------------------------- #
# Snowflake (v1+)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class SnowflakeConfig:
    account: str = field(default_factory=lambda: _env("SNOWFLAKE_ACCOUNT", ""))
    user: str = field(default_factory=lambda: _env("SNOWFLAKE_USER", ""))
    password: str = field(default_factory=lambda: _env("SNOWFLAKE_PASSWORD", ""))
    role: str = field(default_factory=lambda: _env("SNOWFLAKE_ROLE", "SYSADMIN"))
    warehouse: str = field(default_factory=lambda: _env("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"))
    database: str = field(default_factory=lambda: _env("SNOWFLAKE_DATABASE", "SENTIMENT"))
    schema: str = field(default_factory=lambda: _env("SNOWFLAKE_SCHEMA", "PUBLIC"))

    def connector_kwargs(self) -> dict:
        """kwargs for snowflake.connector.connect(...)."""
        return {
            "account": self.account,
            "user": self.user,
            "password": self.password,
            "role": self.role,
            "warehouse": self.warehouse,
            "database": self.database,
            "schema": self.schema,
        }

    def snowpark_config(self) -> dict:
        """config dict for snowflake.snowpark.Session.builder.configs(...)."""
        return self.connector_kwargs()


SNOWFLAKE = SnowflakeConfig()


# --------------------------------------------------------------------------- #
# LLM summarization (v2) -- Groq, OpenAI-compatible
# --------------------------------------------------------------------------- #
GROQ_API_KEY: str = _env("GROQ_API_KEY", "")
# NOTE: Groq deprecated `mixtral-8x7b-32768` (removed in 2025). Valid free-tier
# IDs as of 2026 include llama-3.1-8b-instant (default, fast/cheap) and
# llama-3.3-70b-versatile (higher quality). Verify current IDs at
# https://console.groq.com/docs/models before deploying.
GROQ_MODEL: str = _env("GROQ_MODEL", "llama-3.1-8b-instant")
LLM_BATCH_SIZE: int = _env_int("LLM_BATCH_SIZE", 75)          # 50-100 per spec
LLM_LOOKBACK_MINUTES: int = _env_int("LLM_LOOKBACK_MINUTES", 10)
LLM_MAX_TOKENS: int = _env_int("LLM_MAX_TOKENS", 1024)


# --------------------------------------------------------------------------- #
# Enrichment (v2)
# --------------------------------------------------------------------------- #
KEYBERT_TOP_N: int = _env_int("KEYBERT_TOP_N", 5)
KEYBERT_MODEL: str = _env("KEYBERT_MODEL", "all-MiniLM-L6-v2")
DEDUP_ENABLED: bool = _env_bool("DEDUP_ENABLED", True)
ENRICHMENT_ENABLED: bool = _env_bool("ENRICHMENT_ENABLED", False)  # flip on for v2


# --------------------------------------------------------------------------- #
# Real source connectors (v3)
# --------------------------------------------------------------------------- #
REDDIT_CLIENT_ID: str = _env("REDDIT_CLIENT_ID", "")
REDDIT_CLIENT_SECRET: str = _env("REDDIT_CLIENT_SECRET", "")
REDDIT_USER_AGENT: str = _env("REDDIT_USER_AGENT", "sentiment-pipeline/1.0")
REDDIT_SUBREDDITS: list[str] = _env_list("REDDIT_SUBREDDITS", ["technology", "gadgets"])

TWITTER_BEARER_TOKEN: str = _env("TWITTER_BEARER_TOKEN", "")
TWITTER_KEYWORDS: list[str] = _env_list("TWITTER_KEYWORDS", ["acme widget", "acme app"])

# Anomaly detection (v3)
ANOMALY_STD_THRESHOLD: float = _env_float("ANOMALY_STD_THRESHOLD", 2.0)
ANOMALY_WINDOW_HOURS: int = _env_int("ANOMALY_WINDOW_HOURS", 24)
ANOMALY_MIN_VOLUME: int = _env_int("ANOMALY_MIN_VOLUME", 20)


def validate_for(stage: str) -> list[str]:
    """Return a list of human-readable problems for the requested stage.

    stage in {"kinesis", "s3", "snowflake", "groq", "reddit", "twitter"}.
    An empty list means the relevant config looks complete.
    """
    problems: list[str] = []
    if stage == "s3" and not LOCAL_MODE and not S3_BUCKET:
        problems.append("S3_BUCKET is not set (required unless LOCAL_MODE=true).")
    if stage == "snowflake":
        if not SNOWFLAKE.account:
            problems.append("SNOWFLAKE_ACCOUNT is not set.")
        if not SNOWFLAKE.user:
            problems.append("SNOWFLAKE_USER is not set.")
        if not SNOWFLAKE.password:
            problems.append("SNOWFLAKE_PASSWORD is not set.")
    if stage == "groq" and not GROQ_API_KEY:
        problems.append("GROQ_API_KEY is not set (get one free at console.groq.com).")
    if stage == "reddit" and not (REDDIT_CLIENT_ID and REDDIT_CLIENT_SECRET):
        problems.append("REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET not set.")
    if stage == "twitter" and not TWITTER_BEARER_TOKEN:
        problems.append("TWITTER_BEARER_TOKEN is not set.")
    return problems
