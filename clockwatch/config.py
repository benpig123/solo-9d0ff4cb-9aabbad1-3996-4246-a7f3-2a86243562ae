"""Configuration from environment variables (Docker-friendly)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on", "y"}


@dataclass(frozen=True)
class Config:
    db_path: str = "/data/clockwatch.sqlite3"
    threshold_ms: float = 50.0
    sample_interval_s: float = 10.0
    host: str = "0.0.0.0"
    port: int = 8080
    #: Run the periodic sampler thread inside the web process.  Turn it off
    #: in the split Compose topology where the standalone `sampler` service
    #: owns periodic sampling; the page's "立即采样" button still works.
    embedded_sampler: bool = True

    @property
    def threshold_ns(self) -> int:
        return int(self.threshold_ms * 1e6)


def load_config() -> Config:
    return Config(
        db_path=os.environ.get("CLOCKWATCH_DB", "/data/clockwatch.sqlite3"),
        threshold_ms=float(os.environ.get("CLOCKWATCH_THRESHOLD_MS", "50")),
        sample_interval_s=float(os.environ.get("CLOCKWATCH_INTERVAL_S", "10")),
        host=os.environ.get("CLOCKWATCH_HOST", "0.0.0.0"),
        port=int(os.environ.get("CLOCKWATCH_PORT", "8080")),
        embedded_sampler=_env_bool("CLOCKWATCH_EMBEDDED_SAMPLER", True),
    )
