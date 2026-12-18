"""Runtime configuration, loaded from environment variables with validated defaults."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path


class ConfigError(ValueError):
    """Raised when an environment variable is missing or out of range."""


@dataclass(frozen=True, slots=True)
class Settings:
    db_path: Path
    artifact_dir: Path
    contract_path: Path
    quarantine_threshold: float
    max_attempts: int
    backoff_base_seconds: float
    backoff_max_seconds: float
    http_timeout_seconds: float
    watermark_lookback_seconds: float = 0.0

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        source = os.environ if env is None else env
        settings = cls(
            db_path=Path(source.get("PIPELINE_DB_PATH", "data/pipeline.duckdb")),
            artifact_dir=Path(source.get("PIPELINE_ARTIFACT_DIR", "artifacts")),
            contract_path=Path(source.get("PIPELINE_CONTRACT_PATH", "data/contracts/orders.json")),
            quarantine_threshold=_float(source, "PIPELINE_QUARANTINE_THRESHOLD", 0.05),
            max_attempts=_int(source, "PIPELINE_MAX_ATTEMPTS", 3),
            backoff_base_seconds=_float(source, "PIPELINE_BACKOFF_BASE_SECONDS", 0.5),
            backoff_max_seconds=_float(source, "PIPELINE_BACKOFF_MAX_SECONDS", 8.0),
            http_timeout_seconds=_float(source, "PIPELINE_HTTP_TIMEOUT_SECONDS", 10.0),
            watermark_lookback_seconds=_float(
                source, "PIPELINE_WATERMARK_LOOKBACK_SECONDS", 0.0
            ),
        )
        settings.validate()
        return settings

    def validate(self) -> None:
        if not 0.0 < self.quarantine_threshold <= 1.0:
            raise ConfigError("PIPELINE_QUARANTINE_THRESHOLD must be in (0, 1]")
        if self.max_attempts < 1:
            raise ConfigError("PIPELINE_MAX_ATTEMPTS must be >= 1")
        if self.backoff_base_seconds <= 0:
            raise ConfigError("PIPELINE_BACKOFF_BASE_SECONDS must be > 0")
        if self.backoff_max_seconds < self.backoff_base_seconds:
            raise ConfigError(
                "PIPELINE_BACKOFF_MAX_SECONDS must be >= PIPELINE_BACKOFF_BASE_SECONDS"
            )
        if self.http_timeout_seconds <= 0:
            raise ConfigError("PIPELINE_HTTP_TIMEOUT_SECONDS must be > 0")
        if self.watermark_lookback_seconds < 0:
            raise ConfigError("PIPELINE_WATERMARK_LOOKBACK_SECONDS must be >= 0")


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
