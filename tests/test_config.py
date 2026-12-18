"""Configuration parsing and validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.config import ConfigError, Settings


def test_defaults_when_env_is_empty() -> None:
    settings = Settings.from_env({})
    assert settings.db_path == Path("data/pipeline.duckdb")
    assert settings.artifact_dir == Path("artifacts")
    assert settings.contract_path == Path("data/contracts/orders.json")
    assert settings.quarantine_threshold == 0.05
    assert settings.max_attempts == 3
    assert settings.backoff_base_seconds == 0.5
    assert settings.backoff_max_seconds == 8.0
    assert settings.http_timeout_seconds == 10.0
    assert settings.watermark_lookback_seconds == 0.0


def test_all_values_read_from_env() -> None:
    env = {
        "PIPELINE_DB_PATH": "/tmp/x.duckdb",
        "PIPELINE_ARTIFACT_DIR": "/tmp/art",
        "PIPELINE_CONTRACT_PATH": "/tmp/contract.json",
        "PIPELINE_QUARANTINE_THRESHOLD": "0.10",
        "PIPELINE_MAX_ATTEMPTS": "5",
        "PIPELINE_BACKOFF_BASE_SECONDS": "0.1",
        "PIPELINE_BACKOFF_MAX_SECONDS": "1.5",
        "PIPELINE_HTTP_TIMEOUT_SECONDS": "2.5",
        "PIPELINE_WATERMARK_LOOKBACK_SECONDS": "90",
    }
    settings = Settings.from_env(env)
    assert settings.db_path == Path("/tmp/x.duckdb")
    assert settings.artifact_dir == Path("/tmp/art")
    assert settings.contract_path == Path("/tmp/contract.json")
    assert settings.quarantine_threshold == 0.10
    assert settings.max_attempts == 5
    assert settings.backoff_base_seconds == 0.1
    assert settings.backoff_max_seconds == 1.5
    assert settings.http_timeout_seconds == 2.5
    assert settings.watermark_lookback_seconds == 90.0


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("PIPELINE_QUARANTINE_THRESHOLD", "0", "(0, 1]"),
        ("PIPELINE_QUARANTINE_THRESHOLD", "1.5", "(0, 1]"),
        ("PIPELINE_QUARANTINE_THRESHOLD", "abc", "must be a number"),
        ("PIPELINE_MAX_ATTEMPTS", "0", ">= 1"),
        ("PIPELINE_MAX_ATTEMPTS", "x", "must be an integer"),
        ("PIPELINE_BACKOFF_BASE_SECONDS", "0", "> 0"),
        ("PIPELINE_BACKOFF_MAX_SECONDS", "0.1", ">="),
        ("PIPELINE_HTTP_TIMEOUT_SECONDS", "-1", "> 0"),
        ("PIPELINE_WATERMARK_LOOKBACK_SECONDS", "-1", ">= 0"),
        ("PIPELINE_WATERMARK_LOOKBACK_SECONDS", "x", "must be a number"),
    ],
)
def test_invalid_env_rejected(name: str, value: str, message: str) -> None:
    base = {"PIPELINE_BACKOFF_BASE_SECONDS": "0.5", "PIPELINE_BACKOFF_MAX_SECONDS": "1"}
    base[name] = value
    with pytest.raises(ConfigError, match=message.replace("(", r"\(").replace("]", r"\]")):
        Settings.from_env(base)


def test_threshold_one_is_allowed() -> None:
    settings = Settings.from_env({"PIPELINE_QUARANTINE_THRESHOLD": "1"})
    assert settings.quarantine_threshold == 1.0
