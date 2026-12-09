"""Shared helpers for the ClickHouse Cloud service migration toolkit."""

import os

PASSWORD_ENV = {"source": "CH_SOURCE_PASSWORD", "target": "CH_TARGET_PASSWORD"}

METHODS = ("remote_secure", "backup_restore")


def resolve_password(cfg: dict, side: str) -> str:
    """Env var (CH_SOURCE_PASSWORD / CH_TARGET_PASSWORD) wins over the config file."""
    return os.environ.get(PASSWORD_ENV[side]) or cfg.get(side, {}).get("password") or ""
