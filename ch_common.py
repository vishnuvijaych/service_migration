"""Shared helpers for the ClickHouse Cloud service migration toolkit."""

import os
import sys

PASSWORD_ENV = {"source": "CH_SOURCE_PASSWORD", "target": "CH_TARGET_PASSWORD"}
# Names used before any-direction support (source was always GCP, target AWS)
LEGACY_PASSWORD_ENV = {"source": "CH_GCP_PASSWORD", "target": "CH_AWS_PASSWORD"}
_warned = set()

METHODS = ("remote_secure", "backup_restore")


def resolve_password(cfg: dict, side: str) -> str:
    """
    Env var (CH_SOURCE_PASSWORD / CH_TARGET_PASSWORD) wins over the config file.
    The old CH_GCP_PASSWORD / CH_AWS_PASSWORD still work, with a warning.
    """
    pw = os.environ.get(PASSWORD_ENV[side])
    if not pw and os.environ.get(LEGACY_PASSWORD_ENV[side]):
        pw = os.environ[LEGACY_PASSWORD_ENV[side]]
        if side not in _warned:
            _warned.add(side)
            print(f"WARNING: {LEGACY_PASSWORD_ENV[side]} is deprecated — use {PASSWORD_ENV[side]}",
                  file=sys.stderr)
    return pw or cfg.get(side, {}).get("password") or ""
