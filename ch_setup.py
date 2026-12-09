#!/usr/bin/env python3
"""
ch_setup.py — One-time service configuration wizard.

Creates or updates services/<service>.json. Run once before migrating a service.
Re-running is safe — existing values shown as defaults.

Passwords can be left blank and supplied at runtime via CH_SOURCE_PASSWORD /
CH_TARGET_PASSWORD (preferred — keeps them out of the config file).

Usage:
    uv run ch_setup.py --service alpha          # interactive wizard
    uv run ch_setup.py --service alpha --from-json config.json  # load from file, test, save
    uv run ch_setup.py --list                   # show all configured services
    uv run ch_setup.py --show alpha             # print config (passwords masked)
"""

import argparse
import getpass
import json
import os
import sys
from pathlib import Path

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: clickhouse-connect missing — run: uv sync")
    sys.exit(1)

from ch_common import METHODS, PASSWORD_ENV, resolve_password

_BASE        = Path(__file__).parent
SERVICES_DIR = _BASE / "services"
SERVICES_DIR.mkdir(exist_ok=True)

# ── helpers ───────────────────────────────────────────────────────────────────

def config_path(service: str) -> Path:
    return SERVICES_DIR / f"{service}.json"

def load_config(service: str) -> dict:
    p = config_path(service)
    return json.loads(p.read_text()) if p.exists() else {}

def save_config(service: str, cfg: dict) -> None:
    p = config_path(service)
    p.write_text(json.dumps(cfg, indent=2))
    os.chmod(p, 0o600)
    print(f"\n  ✓  Config saved → {p}  (mode 600)")

def masked(cfg: dict) -> dict:
    import copy
    c = copy.deepcopy(cfg)
    for side in ("source", "target"):
        if side in c and c[side].get("password"):
            c[side]["password"] = "***"
    for k in ("access_key_id", "secret_access_key", "azure_connection_string"):
        if c.get("backup", {}).get(k):
            c["backup"][k] = "***"
    return c

def ask(prompt: str, default: str = "", secret: bool = False) -> str:
    show = f" [{default}]" if default else ""
    fp   = f"    {prompt}{show}: "
    val  = getpass.getpass(fp) if secret else input(fp).strip()
    return val or default

def connect(host, port, user, password, label) -> tuple:
    """Returns (client, version_str) or (None, error_str)."""
    try:
        c = clickhouse_connect.get_client(
            host=host, port=int(port), user=user, password=password,
            secure=True, connect_timeout=15, send_receive_timeout=30,
        )
        v = c.server_version
        return c, v
    except Exception as e:
        return None, str(e)

def detect_ts_columns(client, database: str, table: str) -> list[str]:
    """Return DateTime/Date columns — candidates for delta_column."""
    rows = client.query(f"""
        SELECT name FROM system.columns
        WHERE database = '{database}'
          AND table    = '{table}'
          AND (type LIKE 'DateTime%' OR type LIKE 'Date%')
        ORDER BY position
    """).result_rows
    return [r[0] for r in rows]

def get_tables(client, database: str) -> list[str]:
    rows = client.query(f"""
        SELECT name FROM system.tables
        WHERE database = '{database}'
          AND engine    LIKE '%MergeTree'
        ORDER BY name
    """).result_rows
    return [r[0] for r in rows]

# ── wizard ────────────────────────────────────────────────────────────────────

def run_wizard(service: str, from_json: str | None) -> None:
    existing = load_config(service)

    # Seed defaults from template
    cfg = {
        "service":  service,
        "phase":    existing.get("phase", "setup"),
        "source":   existing.get("source",   {"host": "", "port": 8443, "user": "default", "password": "", "database": "default"}),
        "target":   existing.get("target",   {"host": "", "port": 8443, "user": "default", "password": "", "database": "default"}),
        "migration": existing.get("migration", {
            "table_workers":              5,
            "delta_window_hours":         1,
            "lag_threshold_sec":          60,
            "anchor_safety_buffer_hours": 1,
            "method":                     "remote_secure",
        }),
        "backup":  existing.get("backup", {
            "storage":           "s3",
            "url":               "",
            "source_role_arn":   "",
            "target_role_arn":   "",
            "azure_container":   "",
            "poll_interval_sec": 30,
        }),
        "tables":  existing.get("tables",  {}),   # per-table overrides
        "anchors": existing.get("anchors", {}),   # populated at Phase 1 start
        "notes":   existing.get("notes",   ""),
    }

    if from_json:
        p = Path(from_json)
        if not p.exists():
            print(f"ERROR: {from_json} not found")
            sys.exit(1)
        override = json.loads(p.read_text())
        cfg.update(override)
        cfg["service"] = service
        print(f"  Loaded from {from_json}")
    else:
        # Interactive
        print(f"\n{'='*55}")
        print(f"  Setup wizard: {service}")
        print(f"  Press Enter to keep current value.")
        print(f"{'='*55}\n")

        for side in ("source", "target"):
            print(f"\n{side.upper()} service:")
            cfg[side]["host"]     = ask("Hostname",  cfg[side]["host"])
            cfg[side]["port"]     = int(ask("Port",  str(cfg[side]["port"])))
            cfg[side]["user"]     = ask("Username",  cfg[side]["user"])
            cfg[side]["password"] = ask(f"Password (blank = use ${PASSWORD_ENV[side]})",
                                        cfg[side]["password"], secret=True)
            cfg[side]["database"] = ask("Database",  cfg[side]["database"])

        print("\nPHASE 1 METHOD:")
        print("    remote_secure   target pulls tables from source over the network")
        print("    backup_restore  BACKUP to object storage on source, RESTORE on target")
        method = ask(f"Method {METHODS}", cfg["migration"].get("method", "remote_secure"))
        if method not in METHODS:
            print(f"ERROR: method must be one of {METHODS}")
            sys.exit(1)
        cfg["migration"]["method"] = method

        if method == "backup_restore":
            bk = cfg["backup"]
            print("\nBACKUP storage (secrets come from env vars, never this file):")
            print("    CH_BACKUP_ACCESS_KEY_ID / CH_BACKUP_SECRET_ACCESS_KEY  (S3 keys or GCS HMAC)")
            print("    CH_BACKUP_AZURE_CONNECTION_STRING                       (Azure)")
            bk["storage"] = ask("Storage (s3 / gcs / azure)", bk.get("storage", "s3"))
            if bk["storage"] == "azure":
                bk["azure_container"] = ask("Azure container", bk.get("azure_container", ""))
            else:
                bk["url"] = ask("Bucket URL prefix", bk.get("url", ""))
            if bk["storage"] == "s3":
                print("    IAM role ARNs only work for a side hosted on AWS; leave blank to use keys.")
                bk["source_role_arn"] = ask("Source role ARN", bk.get("source_role_arn", ""))
                bk["target_role_arn"] = ask("Target role ARN", bk.get("target_role_arn", ""))

        print("\nMIGRATION settings:")
        cfg["migration"]["table_workers"]             = int(ask("Parallel table workers",          str(cfg["migration"]["table_workers"])))
        cfg["migration"]["delta_window_hours"]        = int(ask("Delta window size (hours)",        str(cfg["migration"]["delta_window_hours"])))
        cfg["migration"]["lag_threshold_sec"]         = int(ask("Lag threshold to stop catch-up (sec)", str(cfg["migration"]["lag_threshold_sec"])))
        cfg["migration"]["anchor_safety_buffer_hours"]= int(ask("Anchor safety buffer (hours before anchor)", str(cfg["migration"]["anchor_safety_buffer_hours"])))
        cfg["notes"] = ask("Notes (optional)", cfg.get("notes", ""))

    # ── Connection test ────────────────────────────────────────────────────────
    print("\n  Testing connections...")

    src_client, src_info = connect(
        cfg["source"]["host"], cfg["source"]["port"],
        cfg["source"]["user"], resolve_password(cfg, "source"), "Source"
    )
    if src_client:
        print(f"  ✓  Source connected  (ClickHouse {src_info})")
    else:
        print(f"  ✗  Source FAILED: {src_info}")

    tgt_client, tgt_info = connect(
        cfg["target"]["host"], cfg["target"]["port"],
        cfg["target"]["user"], resolve_password(cfg, "target"), "Target"
    )
    if tgt_client:
        print(f"  ✓  Target connected  (ClickHouse {tgt_info})")
    else:
        print(f"  ✗  Target FAILED: {tgt_info}")

    if not src_client or not tgt_client:
        ans = ask("\n  Connection test failed. Save config anyway?", "no").lower()
        if ans not in ("y", "yes"):
            print("  Config not saved.")
            sys.exit(1)

    # ── Auto-detect per-table timestamp columns ────────────────────────────────
    if src_client:
        database = cfg["source"]["database"]
        print(f"\n  Scanning tables in '{database}' for timestamp columns...")
        tables = get_tables(src_client, database)

        if not tables:
            print(f"  (no MergeTree tables found in '{database}')")
        else:
            static_tables = []
            for table in tables:
                ts_cols = detect_ts_columns(src_client, database, table)
                existing_tbl = cfg["tables"].get(table, {})

                if not ts_cols:
                    # No timestamp column — mark as static
                    cfg["tables"][table] = {**existing_tbl, "static": True, "delta_column": None}
                    static_tables.append(table)
                    print(f"  ⚠   {table:<35} no DateTime column — marked STATIC (full copy, skip in delta)")
                else:
                    # Use first DateTime column as default, allow override
                    default_col = existing_tbl.get("delta_column") or ts_cols[0]
                    if not from_json and len(ts_cols) > 1:
                        print(f"  ?   {table:<35} multiple DateTime columns: {ts_cols}")
                        chosen = ask(f"      delta_column for {table}", default_col)
                    else:
                        chosen = default_col
                    cfg["tables"][table] = {**existing_tbl, "static": False, "delta_column": chosen}
                    print(f"  ✓   {table:<35} delta_column = {chosen}")

            if static_tables:
                print(f"\n  Static tables (no timestamp — full copy in Phase 1, skipped in delta):")
                for t in static_tables:
                    print(f"    • {t}")

    save_config(service, cfg)
    print(f"\n  Next: uv run ch_migrate.py --service {service} --dry-run")


# ── list / show ───────────────────────────────────────────────────────────────

def list_services() -> None:
    cfgs = sorted(SERVICES_DIR.glob("*.json"))
    if not cfgs:
        print("No services configured. Run: uv run ch_setup.py --service <name>")
        return
    print(f"\n{'Service':<20} {'Phase':<22} {'Source':<40} {'Target'}")
    print("-" * 110)
    for p in cfgs:
        try:
            c = json.loads(p.read_text())
            phase = c.get("phase", "?")
            src   = c.get("source", {}).get("host", "?")
            tgt   = c.get("target", {}).get("host", "?")
            print(f"  {p.stem:<18} {phase:<22} {src:<40} {tgt}")
        except Exception:
            print(f"  {p.stem:<18} (unreadable)")

def show_service(service: str) -> None:
    cfg = load_config(service)
    if not cfg:
        print(f"No config for '{service}'. Run: uv run ch_setup.py --service {service}")
        sys.exit(1)
    print(json.dumps(masked(cfg), indent=2))


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser(description="ClickHouse migration config wizard")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--service", help="Service name to configure")
    g.add_argument("--list",    action="store_true")
    g.add_argument("--show",    metavar="SERVICE")
    p.add_argument("--from-json", help="Load config from a JSON file instead of prompting")
    args = p.parse_args()

    if args.list:               list_services()
    elif args.show:             show_service(args.show)
    else:                       run_wizard(args.service, args.from_json)

if __name__ == "__main__":
    main()
