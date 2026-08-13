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
# Per-shard sequence-number checkpoints so the consumer can resume with
# AFTER_SEQUENCE_NUMBER instead of LATEST after a restart (GAPS.md A1).
KINESIS_CHECKPOINT_PATH: str = _env("KINESIS_CHECKPOINT_PATH", "./.kinesis_checkpoints.json")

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
    # Optional key-pair auth (GAPS.md S3) -- preferred over password auth for
    # service accounts. Takes precedence over `password` when set.
    private_key_path: str = field(
        default_factory=lambda: _env("SNOWFLAKE_PRIVATE_KEY_PATH", "")
    )
    private_key_passphrase: str = field(
        default_factory=lambda: _env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "")
    )
    # Default is SYSADMIN for a smooth first run; GAPS.md S3 recommends
    # pointing this at a least-privilege role (see sql/roles.sql) once you're
    # past initial setup.
    role: str = field(default_factory=lambda: _env("SNOWFLAKE_ROLE", "SYSADMIN"))
    warehouse: str = field(default_factory=lambda: _env("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"))
    database: str = field(default_factory=lambda: _env("SNOWFLAKE_DATABASE", "SENTIMENT"))
    schema: str = field(default_factory=lambda: _env("SNOWFLAKE_SCHEMA", "PUBLIC"))

    def _load_private_key(self) -> bytes:
        """Decrypt the PEM private key at private_key_path into DER bytes."""
        from cryptography.hazmat.backends import default_backend
        from cryptography.hazmat.primitives import serialization

        with open(self.private_key_path, "rb") as fh:
            key = serialization.load_pem_private_key(
                fh.read(),
                password=(
                    self.private_key_passphrase.encode()
                    if self.private_key_passphrase
                    else None
                ),
                backend=default_backend(),
            )
        return key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def connector_kwargs(self) -> dict:
        """kwargs for snowflake.connector.connect(...).

        Forces the session timezone to UTC so every `CURRENT_TIMESTAMP()`
        comparison in this codebase (dashboard, llm_summarizer,
        anomaly_detection) lines up with the UTC values stored in the
        TIMESTAMP_NTZ columns -- fixing it once here fixes every call site at
        once (GAPS.md F2). Uses key-pair auth when SNOWFLAKE_PRIVATE_KEY_PATH
        is set, otherwise falls back to password auth (GAPS.md S3).
        """
        kwargs = {
            "account": self.account,
            "user": self.user,
            "role": self.role,
            "warehouse": self.warehouse,
            "database": self.database,
            "schema": self.schema,
            "session_parameters": {"TIMEZONE": "UTC"},
        }
        if self.private_key_path:
            kwargs["private_key"] = self._load_private_key()
        else:
            kwargs["password"] = self.password
        return kwargs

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
# Prompt-size guards (GAPS.md B4). Social comments can run to 10k+ chars, so
# cap each review and the assembled prompt rather than trusting the source.
LLM_MAX_REVIEW_CHARS: int = _env_int("LLM_MAX_REVIEW_CHARS", 300)
LLM_MAX_PROMPT_CHARS: int = _env_int("LLM_MAX_PROMPT_CHARS", 24_000)
# Cost guardrail (GAPS.md L2): cap groups summarized per run.
LLM_MAX_GROUPS_PER_RUN: int = _env_int("LLM_MAX_GROUPS_PER_RUN", 50)


# --------------------------------------------------------------------------- #
# Enrichment (v2)
# --------------------------------------------------------------------------- #
KEYBERT_TOP_N: int = _env_int("KEYBERT_TOP_N", 5)
KEYBERT_MODEL: str = _env("KEYBERT_MODEL", "all-MiniLM-L6-v2")
DEDUP_ENABLED: bool = _env_bool("DEDUP_ENABLED", True)
# Bounds the in-memory dedup hash set (GAPS.md A3) -- an LRU cap so a
# long-running consumer doesn't grow this set forever. Dedup state still
# resets on restart; that's a known, documented limitation, not fixed here.
DEDUP_MAX_HASHES: int = _env_int("DEDUP_MAX_HASHES", 200_000)
ENRICHMENT_ENABLED: bool = _env_bool("ENRICHMENT_ENABLED", False)  # flip on for v2


# --------------------------------------------------------------------------- #
# Real source connectors (v3)
# --------------------------------------------------------------------------- #
# Salt for pseudonymizing author ids (GAPS.md S5). An unsalted hash of an
# enumerable username is a dictionary lookup away from re-identification, so
# author ids are HMAC'd with this key. Set it to a long random string in .env
# and keep it stable -- changing it re-pseudonymizes every future record.
AUTHOR_HASH_KEY: str = _env("AUTHOR_HASH_KEY", "")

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
    if stage == "kinesis" and not LOCAL_MODE:
        if not KINESIS_STREAM_NAME:
            problems.append("KINESIS_STREAM_NAME is not set.")
        try:
            import boto3

            if boto3.Session().get_credentials() is None:
                problems.append(
                    "No AWS credentials found (checked the standard boto3 "
                    "chain: env vars, ~/.aws/credentials, IAM role)."
                )
        except ImportError:
            problems.append("boto3 is not installed; required for Kinesis mode.")
    if stage == "s3" and not LOCAL_MODE and not S3_BUCKET:
        problems.append("S3_BUCKET is not set (required unless LOCAL_MODE=true).")
    if stage == "snowflake":
        if not SNOWFLAKE.account:
            problems.append("SNOWFLAKE_ACCOUNT is not set.")
        if not SNOWFLAKE.user:
            problems.append("SNOWFLAKE_USER is not set.")
        if not SNOWFLAKE.password and not SNOWFLAKE.private_key_path:
            problems.append(
                "Neither SNOWFLAKE_PASSWORD nor SNOWFLAKE_PRIVATE_KEY_PATH is set."
            )
    if stage == "groq" and not GROQ_API_KEY:
        problems.append("GROQ_API_KEY is not set (get one free at console.groq.com).")
    if stage == "reddit" and not (REDDIT_CLIENT_ID and REDDIT_CLIENT_SECRET):
        problems.append("REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET not set.")
    if stage == "twitter" and not TWITTER_BEARER_TOKEN:
        problems.append("TWITTER_BEARER_TOKEN is not set.")
    return problems
