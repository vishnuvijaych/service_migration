#!/usr/bin/env python3
"""
ch_migrate.py — Migration runner with phase state machine.

Migrates one database from a source ClickHouse Cloud service to a target
service, in any direction (GCP, AWS, Azure, any region).

Reads config from services/<service>.json (created by ch_setup.py).
Every run writes a result snapshot to runs/ and a log to logs/.

Phase 1 methods (migration.method in config, or --method):
    remote_secure   target pulls each table via remoteSecure() over the network
    backup_restore  BACKUP DATABASE on source to object storage (S3 / GCS / Azure),
                    then RESTORE DATABASE on target — no service-to-service traffic
Phase 2 (delta catch-up) always uses remoteSecure() for the bounded windows.

Phase flow:
    setup → phase1_complete → ready_for_cutover → cutover_complete

Usage:
    uv run ch_migrate.py --service alpha --dry-run         # always first
    uv run ch_migrate.py --service alpha --pre-check       # baseline, no data
    uv run ch_migrate.py --service alpha                   # Phase 1 (config method)
    uv run ch_migrate.py --service alpha --method backup_restore
    uv run ch_migrate.py --service alpha --truncate-target # Phase 1 re-run
    uv run ch_migrate.py --service alpha --phase2          # Phase 2 catch-up
    uv run ch_migrate.py --service alpha --phase2 --confirm-dual-write  # non-interactive
    uv run ch_migrate.py --service alpha --phase2 --dual-write-start "2026-01-01 12:00:00"
    uv run ch_migrate.py --service alpha --verify-cutover  # post-cutover checks
    uv run ch_migrate.py --service alpha --list-runs       # past runs
"""

import argparse
import json
import logging
import os
import signal
import sys
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, asdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Optional

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: clickhouse-connect missing — run: uv sync")
    sys.exit(1)

from ch_common import METHODS, resolve_password

# ── Paths — always relative to script location, not CWD (R3-7) ──────────────
_BASE        = Path(__file__).parent
SERVICES_DIR = _BASE / "services"
RUNS_DIR     = _BASE / "runs";  RUNS_DIR.mkdir(exist_ok=True)
LOGS_DIR     = _BASE / "logs";  LOGS_DIR.mkdir(exist_ok=True)

_REDACT = "[REDACTED]"

# ── Logging ───────────────────────────────────────────────────────────────────

def setup_logging(service: str, run_ts: str) -> Path:
    log_path = LOGS_DIR / f"{service}_{run_ts}.log"
    fmt = logging.Formatter("%(asctime)s  %(levelname)-7s  %(message)s", datefmt="%H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.handlers.clear()
    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    root.addHandler(ch)
    fh = logging.FileHandler(log_path)
    fh.setFormatter(fmt)
    root.addHandler(fh)
    return log_path

log = logging.getLogger("ch_migrate")

# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class ConnCfg:
    host:        str
    user:        str
    password:    str
    database:    str
    http_port:   int  = 8443   # HTTPS — clickhouse-connect
    native_port: int  = 9440   # used INSIDE remoteSecure() SQL only

@dataclass
class TableResult:
    table:        str
    status:       str   # ok | failed | skipped | resumed
    source_rows:  int   = 0
    target_rows:  int   = 0
    duration_sec: float = 0.0
    ddl:          str   = ""
    error:        str   = ""

# ── SQL helpers ───────────────────────────────────────────────────────────────

def _q(s: str) -> str:
    """Escape single quotes in identifiers used inside SQL string literals (R4-1)."""
    return s.replace("'", "''")

# ── Config ────────────────────────────────────────────────────────────────────

def load_cfg(service: str) -> dict:
    p = SERVICES_DIR / f"{service}.json"
    if not p.exists():
        print(f"ERROR: No config for '{service}'. Run: python ch_setup.py --service {service}")
        sys.exit(1)
    return json.loads(p.read_text())

def save_cfg(service: str, cfg: dict) -> None:
    """Atomic write via temp-file rename to avoid corruption on crash (R2-4)."""
    p   = SERVICES_DIR / f"{service}.json"
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(cfg, indent=2))
    os.chmod(tmp, 0o600)
    tmp.rename(p)

def conn_cfg(cfg: dict, side: str) -> ConnCfg:
    s = cfg[side]
    return ConnCfg(
        host=s["host"], user=s.get("user", "default"),
        password=resolve_password(cfg, side), database=s.get("database", "default"),
        http_port=s.get("port", 8443), native_port=s.get("native_port", 9440),
    )

def make_client(cc: ConnCfg):
    """New client every call — clickhouse_connect is NOT thread-safe."""
    return clickhouse_connect.get_client(
        host=cc.host, port=cc.http_port, user=cc.user,
        password=cc.password, secure=True,
        connect_timeout=30, send_receive_timeout=3600,
    )

# ── Run persistence ───────────────────────────────────────────────────────────

def save_run(service: str, ts: str, payload: dict) -> Path:
    p = RUNS_DIR / f"{service}_{ts}.json"
    p.write_text(json.dumps(payload, indent=2, default=str))
    log.info(f"Run record → {p}")
    return p

def list_runs(service: str) -> None:
    runs = sorted(RUNS_DIR.glob(f"{service}_*.json"), reverse=True)
    if not runs:
        print(f"No runs for '{service}'.")
        return
    print(f"\n{'File':<52} {'Phase':<25} {'Status':<12} {'Started'}")
    print("-" * 115)
    for p in runs:
        try:
            r = json.loads(p.read_text())
            print(f"  {p.name:<50} {r.get('phase','?'):<25} {r.get('status','?'):<12} {r.get('started_at','?')}")
        except Exception:
            print(f"  {p.name}  (unreadable)")

# ── ClickHouse query helpers ──────────────────────────────────────────────────

def get_mergetree_tables(client, database: str) -> list[str]:
    rows = client.query(f"""
        SELECT name FROM system.tables
        WHERE database='{_q(database)}' AND engine LIKE '%MergeTree'
        ORDER BY name
    """).result_rows
    return [r[0] for r in rows]

def get_mv_targets(client, database: str) -> set[str]:
    try:
        rows = client.query(f"""
            SELECT DISTINCT arrayJoin(dependencies_table)
            FROM system.tables
            WHERE database='{_q(database)}' AND engine='MaterializedView'
        """).result_rows
        return {r[0] for r in rows if r[0]}
    except Exception:
        return set()

def get_mvs(client, database: str) -> list[tuple]:
    rows = client.query(f"""
        SELECT name, create_table_query FROM system.tables
        WHERE database='{_q(database)}' AND engine='MaterializedView'
        ORDER BY name
    """).result_rows
    return [(r[0], r[1]) for r in rows]

def get_ddl(client, database: str, table: str) -> str:
    return client.query(f"SHOW CREATE TABLE `{database}`.`{table}`").result_rows[0][0]

def table_exists(client, database: str, table: str) -> bool:
    return client.query(f"""
        SELECT count() FROM system.tables
        WHERE database='{_q(database)}' AND name='{_q(table)}'
    """).result_rows[0][0] > 0

def exact_count(client, database: str, table: str) -> int:
    return client.query(f"SELECT count() FROM `{database}`.`{table}`").result_rows[0][0]

def is_replacing(client, database: str, table: str) -> bool:
    """
    True if the target table engine is a ReplacingMergeTree variant — those
    collapse re-inserted duplicate rows on merge, so Phase 2 window overlap is
    self-healing. Plain MergeTree cannot, so its windows must be made idempotent
    (delete-before-insert). Defaults to False (assume dedup needed) on error.
    """
    try:
        eng = client.query(
            f"SELECT engine FROM system.tables "
            f"WHERE database='{_q(database)}' AND name='{_q(table)}'"
        ).result_rows[0][0]
        return "Replacing" in eng
    except Exception:
        return False

def server_lag_seconds(client, database: str, table: str, col: str) -> Optional[int]:
    """
    Ask the TARGET SERVER for the lag between max(col) and server now().
    This avoids operator-machine clock skew vs server clock (R1-1).
    """
    try:
        v = client.query(f"""
            SELECT dateDiff('second', max({col}), now())
            FROM `{_q(database)}`.`{_q(table)}`
        """).result_rows[0][0]
        return int(v) if v is not None else None
    except Exception:
        return None

def max_ts_str(client, database: str, table: str, col: str) -> Optional[str]:
    """
    Return max(col) as a string for storing as anchor, or None if table is empty.
    Formatted by the server with toString(), i.e. in the column's own timezone —
    the same timezone ClickHouse uses when it parses the string back in a WHERE
    clause. Python's str() of a tz-aware datetime appends "+05:00", which
    ClickHouse can't parse as a DateTime literal.
    """
    try:
        v = client.query(f"""
            SELECT if(count() = 0, NULL, toString(max({col})))
            FROM `{_q(database)}`.`{_q(table)}`
        """).result_rows[0][0]
        return v or None
    except Exception:
        return None

def parse_ts(raw: str) -> datetime:
    """Parse 'YYYY-MM-DD HH:MM:SS[.fff]' (as stored in config) to a naive datetime."""
    return datetime.strptime(raw[:19], "%Y-%m-%d %H:%M:%S")

def mv_source_tables(client, database: str) -> dict[str, list[str]]:
    """Map each table that feeds a materialized view to the MVs it triggers."""
    try:
        rows = client.query(f"""
            SELECT name, arrayFilter(x -> x != '', dependencies_table)
            FROM system.tables
            WHERE database='{_q(database)}' AND length(dependencies_table) > 0
        """).result_rows
        return {name: list(deps) for name, deps in rows if deps}
    except Exception:
        return {}

def active_mutations(client, database: str) -> list[dict]:
    rows = client.query(f"""
        SELECT table, command, parts_to_do FROM system.mutations
        WHERE database='{_q(database)}' AND is_done=0
    """).result_rows
    return [{"table": r[0], "command": r[1], "parts_to_do": r[2]} for r in rows]

def new_tables_since_anchors(client, database: str, anchors: dict, tbl_cfg: dict) -> list[str]:
    """
    Return tables on source that are NOT in anchors and NOT static (R2-6).
    These were created after Phase 1 and won't be caught by Phase 2.
    """
    current = set(get_mergetree_tables(client, database))
    anchored = set(anchors.keys())
    static   = {t for t, tc in tbl_cfg.items() if tc.get("static")}
    return sorted(current - anchored - static)

# ── Guard ─────────────────────────────────────────────────────────────────────

def guard_swap(src: ConnCfg, tgt: ConnCfg, cfg: Optional[dict] = None) -> None:
    """
    Abort if source and target point at the same service (R4-3), or — given cfg —
    if they differ from the hosts Phase 1 ran with. Phase 2 deletes windows on the
    target, so a source/target swapped after Phase 1 would delete production rows.
    """
    if src.host == tgt.host and src.database == tgt.database:
        log.error("ABORT: source and target appear to be the same service. Check config.")
        sys.exit(1)
    hosts = (cfg or {}).get("phase1_hosts")
    if hosts and (hosts.get("source"), hosts.get("target")) != (src.host, tgt.host):
        log.error("ABORT: source/target differ from the ones Phase 1 ran with.")
        log.error(f"  Phase 1: {hosts.get('source')}  →  {hosts.get('target')}")
        log.error(f"  Now    : {src.host}  →  {tgt.host}")
        log.error("  Fix the config, or re-run Phase 1 if the change is intended.")
        sys.exit(1)
    log.info(f"  Direction: {src.host}  →  {tgt.host}")

def confirm_target_writes(tgt: ConnCfg, tgt_client, database: str, tables: list[str],
                          confirm_host: Optional[str]) -> None:
    """
    Phase 1 can TRUNCATE target tables (--truncate-target, resume after a partial
    insert, cleanup after a failure, backup_restore). With any-direction support
    the hostnames no longer tell us which side is production, so when the target
    already holds data the operator must name it: typed, or --confirm-target-host.
    """
    non_empty = [t for t in tables
                 if table_exists(tgt_client, database, t) and exact_count(tgt_client, database, t) > 0]
    if not non_empty:
        return
    log.warning(f"\n  ⚠  The TARGET already has data in {len(non_empty)} table(s): {non_empty[:5]}"
                f"{' …' if len(non_empty) > 5 else ''}")
    log.warning(f"     This run may TRUNCATE tables on the target: {tgt.host}")
    if confirm_host is not None:
        if confirm_host == tgt.host:
            log.info("  --confirm-target-host matches the target — proceeding.")
            return
        log.error(f"ABORT: --confirm-target-host '{confirm_host}' is not the target ({tgt.host}).")
        sys.exit(1)
    if not sys.stdin.isatty():
        log.error("ABORT: non-interactive run — pass --confirm-target-host <target hostname>.")
        sys.exit(1)
    ans = input(f"     Type the target hostname to continue: ").strip()
    if ans != tgt.host:
        print("  Aborted: hostname did not match the target.")
        sys.exit(1)

# ── Progress heartbeat ────────────────────────────────────────────────────────

class HeartbeatLogger:
    """
    Logs 'still running' every interval_sec so the operator knows long
    transfers haven't hung (R3-2).
    """
    def __init__(self, interval_sec: int = 60):
        self._interval = interval_sec
        self._stop     = threading.Event()
        self._thread   = None
        self._start    = time.time()

    def start(self, label: str):
        self._label = label
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=2)

    def _run(self):
        while not self._stop.wait(self._interval):
            elapsed = int(time.time() - self._start)
            log.info(f"  ⏳  {self._label} — still running  ({elapsed}s elapsed)")

# ── Backup / restore pathway ──────────────────────────────────────────────────

BACKUP_DONE    = "BACKUP_CREATED"
RESTORE_DONE   = "RESTORED"
BACKUP_IN_PROGRESS = "CREATING_BACKUP"
BACKUP_FAILED_STATES = {"BACKUP_FAILED", "RESTORE_FAILED", "BACKUP_CANCELLED", "RESTORE_CANCELLED"}

def backup_cfg(cfg: dict) -> dict:
    """Backup storage settings. Secrets come from env vars first, then config."""
    bk = dict(cfg.get("backup", {}))
    bk.setdefault("storage", "s3")
    bk.setdefault("poll_interval_sec", 30)
    bk.setdefault("max_wait_hours", 24)
    bk["access_key_id"] = (os.environ.get("CH_BACKUP_ACCESS_KEY_ID")
                           or bk.get("access_key_id", ""))
    bk["secret_access_key"] = (os.environ.get("CH_BACKUP_SECRET_ACCESS_KEY")
                               or bk.get("secret_access_key", ""))
    bk["azure_connection_string"] = (os.environ.get("CH_BACKUP_AZURE_CONNECTION_STRING")
                                     or bk.get("azure_connection_string", ""))
    return bk

def backup_cfg_errors(bk: dict) -> list[str]:
    errs = []
    storage = bk["storage"]
    if storage in ("s3", "gcs"):
        if not bk.get("url"):
            errs.append("backup.url is required (e.g. https://<bucket>.s3.<region>.amazonaws.com/<prefix> "
                        "or https://storage.googleapis.com/<bucket>/<prefix>)")
        for side in ("source", "target"):
            has_role = bool(bk.get(f"{side}_role_arn"))
            has_keys = bool(bk["access_key_id"] and bk["secret_access_key"])
            if not (has_role or has_keys):
                errs.append(f"no credentials for the {side} side: set backup.{side}_role_arn "
                            f"or CH_BACKUP_ACCESS_KEY_ID / CH_BACKUP_SECRET_ACCESS_KEY")
            if has_role and storage == "gcs":
                errs.append(f"backup.{side}_role_arn only works with S3; GCS needs HMAC keys")
    elif storage == "azure":
        if not bk["azure_connection_string"]:
            errs.append("backup.azure_connection_string (or CH_BACKUP_AZURE_CONNECTION_STRING) is required")
        if not bk.get("azure_container"):
            errs.append("backup.azure_container is required")
    else:
        errs.append(f"backup.storage must be s3, gcs or azure (got '{storage}')")
    return errs

def storage_sql(bk: dict, path: str, side: str, redact: bool) -> str:
    """
    Destination for BACKUP ... TO / source for RESTORE ... FROM.
    GCS goes through the S3 function with HMAC keys. An IAM role ARN
    (extra_credentials) is only usable by a service hosted on AWS, so it is
    configured per side.
    """
    secret = (lambda v: _REDACT) if redact else _q
    if bk["storage"] == "azure":
        return (f"AzureBlobStorage('{secret(bk['azure_connection_string'])}', "
                f"'{_q(bk['azure_container'])}', '{_q(path)}')")
    url  = f"{bk['url'].rstrip('/')}/{path}"
    role = bk.get(f"{side}_role_arn")
    if role:
        return f"S3('{_q(url)}', extra_credentials(role_arn = '{_q(role)}'))"
    # The S3 backup engine takes only (url) or (url, key, secret): no session
    # token, so temporary STS credentials can't be used here.
    return f"S3('{_q(url)}', '{secret(bk['access_key_id'])}', '{secret(bk['secret_access_key'])}')"

def backup_location(bk: dict) -> str:
    """Where backups go, for checking that a saved backup is still reachable as configured."""
    where = bk.get("azure_container") if bk["storage"] == "azure" else bk.get("url", "").rstrip("/")
    return f"{bk['storage']}:{where}"

def backup_sql(bk: dict, database: str, path: str, redact: bool = False) -> str:
    return f"BACKUP DATABASE `{database}` TO {storage_sql(bk, path, 'source', redact)}"

def restore_sql(bk: dict, database: str, path: str, redact: bool = False) -> str:
    return f"RESTORE DATABASE `{database}` FROM {storage_sql(bk, path, 'target', redact)}"

def backup_op_status(client, op_id: str) -> Optional[tuple]:
    """
    Look up an async BACKUP/RESTORE in system.backups. The table is per-replica
    and the HTTP load balancer can route polls to any replica, so check all of them.
    """
    for table in ("clusterAllReplicas(default, system.backups)", "system.backups"):
        try:
            rows = client.query(
                f"SELECT status, error, total_size, bytes_read FROM {table} "
                f"WHERE id = '{_q(op_id)}' ORDER BY start_time DESC LIMIT 1"
            ).result_rows
        except Exception:
            continue
        if rows:
            return rows[0]
    return None

def wait_backup_op(client, op_id: str, label: str, done_status: str,
                   poll_sec: int, max_wait_sec: float) -> tuple[str, str]:
    """Poll until the operation succeeds, fails or times out. Returns (status, error)."""
    missing  = 0
    deadline = time.time() + max_wait_sec
    try:
        while True:
            if time.time() > deadline:
                return "TIMEOUT", (f"{label} id {op_id} still running after {max_wait_sec / 3600:.1f}h "
                                   f"(backup.max_wait_hours); it keeps running server-side")
            st = backup_op_status(client, op_id)
            if st is None:
                missing += 1
                if missing >= 10:
                    return "NOT_FOUND", f"{label} id {op_id} not found in system.backups"
            else:
                status, err, total, read = st
                log.info(f"  {label}: {status}  total={total or 0:,}B  read={read or 0:,}B")
                if status == done_status:
                    return status, ""
                if status in BACKUP_FAILED_STATES:
                    return status, err
            time.sleep(poll_sec)
    except KeyboardInterrupt:
        log.warning(f"  Interrupted. {label} keeps running server-side (id={op_id}).")
        log.warning(f"  Re-run Phase 1 to resume waiting on it.")
        raise

def start_backup_op(client, sql: str) -> tuple[Optional[str], str]:
    """
    Run BACKUP/RESTORE with ASYNC so long operations don't hold the HTTP request open.
    Returns (id, status), or (None, error) if the server rejected the statement
    (bad credentials, bucket permissions, a mismatched database definition, …).
    """
    try:
        op_id, status = client.query(sql + " ASYNC").result_rows[0][:2]
        return op_id, status
    except Exception as e:
        return None, str(e)

def transfer_backup_restore(service: str, src: ConnCfg, tgt: ConnCfg, cfg: dict,
                            run: dict, tables: list[str], ts: str,
                            truncate: bool, dry_run: bool) -> list[TableResult]:
    """
    Phase 1 data movement via object storage. RESTORE DATABASE recreates tables,
    views and MVs on the target; restored parts don't trigger MVs, so no double counting.
    """
    database   = src.database
    bk         = backup_cfg(cfg)
    poll_sec   = int(bk["poll_interval_sec"])
    max_wait   = float(bk["max_wait_hours"]) * 3600
    src_client = make_client(src)
    tgt_client = make_client(tgt)
    state      = cfg.get("backup_state", {})
    reuse      = bool(state.get("reusable"))
    path       = state["path"] if reuse else f"{service}/{database}/{ts}"

    log.info(f"\n[Step 1] Backup  {src.host} → {bk['storage']}  path={path}")
    log.info(f"    {backup_sql(bk, database, path, redact=True)}")
    log.info(f"[Step 2] Restore {bk['storage']} → {tgt.host}")
    log.info(f"    {restore_sql(bk, database, path, redact=True)}")
    run["backup"] = {"storage": bk["storage"], "path": path, "reused": reuse}

    if dry_run:
        return [TableResult(table=t, status="skipped") for t in tables]

    # RESTORE refuses non-empty tables; appending would duplicate data.
    non_empty = [t for t in tables
                 if table_exists(tgt_client, database, t) and exact_count(tgt_client, database, t) > 0]
    if non_empty and not truncate:
        log.error(f"  Target tables already contain data: {non_empty}")
        log.error(f"  Re-run with --truncate-target to clear them before restoring.")
        run["status"] = "aborted_target_not_empty"
        return [TableResult(table=t, status="failed", error="target not empty") for t in non_empty]
    for t in non_empty:
        tgt_client.command(f"TRUNCATE TABLE `{database}`.`{t}`")
        log.info(f"  [TRUNCATE] {t}")

    start = time.time()

    # ── Backup (skipped when a previous run's backup is reusable) ────────────
    if state.get("status") == BACKUP_DONE and reuse:
        log.info(f"  Reusing completed backup from {state.get('created_at')}")
    else:
        if reuse and state.get("backup_id"):
            backup_id = state["backup_id"]
            log.info(f"  Resuming wait on in-flight backup {backup_id}")
        else:
            backup_id, status = start_backup_op(src_client, backup_sql(bk, database, path))
            if backup_id is None:
                log.error(f"  ✗  BACKUP rejected by the source: {status}")
                run["backup"].update(backup_status="START_FAILED", backup_error=status)
                return [TableResult(table=t, status="failed", error="backup not started") for t in tables]
            log.info(f"  Backup started: id={backup_id} status={status}")
            # The anchors recorded just before this backup belong to it: a reused
            # backup must come with these anchors, or Phase 2 starts too late.
            cfg["backup_state"] = {"path": path, "database": database, "backup_id": backup_id,
                                   "status": status, "created_at": ts, "reusable": True,
                                   "anchors": cfg.get("anchors", {}),
                                   "location": backup_location(bk)}
            save_cfg(service, cfg)
        status, err = wait_backup_op(src_client, backup_id, "backup", BACKUP_DONE, poll_sec, max_wait)
        cfg["backup_state"].update(status=status)
        # A timed-out backup may still finish: keep it so the next run resumes waiting
        if status not in (BACKUP_DONE, "TIMEOUT"):
            cfg["backup_state"]["reusable"] = False
        save_cfg(service, cfg)
        run["backup"].update(backup_id=backup_id, backup_status=status, backup_error=err)
        if status != BACKUP_DONE:
            log.error(f"  ✗  Backup {status}: {err}")
            return [TableResult(table=t, status="failed", error=f"backup {status}") for t in tables]
        log.info(f"  ✓  Backup complete ({time.time()-start:.0f}s)")

    # ── Restore ──────────────────────────────────────────────────────────────
    restore_id, status = start_backup_op(tgt_client, restore_sql(bk, database, path))
    if restore_id is None:
        log.error(f"  ✗  RESTORE rejected by the target: {status}")
        log.error(f"  The backup is kept and will be reused on the next run.")
        run["backup"].update(restore_status="START_FAILED", restore_error=status)
        return [TableResult(table=t, status="failed", error="restore not started") for t in tables]
    log.info(f"  Restore started: id={restore_id} status={status}")
    status, err = wait_backup_op(tgt_client, restore_id, "restore", RESTORE_DONE, poll_sec, max_wait)
    run["backup"].update(restore_id=restore_id, restore_status=status, restore_error=err)
    duration = time.time() - start
    if status != RESTORE_DONE:
        log.error(f"  ✗  Restore {status}: {err}")
        log.error(f"  The backup is kept and will be reused. Partially restored tables must be")
        log.error(f"  cleared first: re-run with --truncate-target.")
        return [TableResult(table=t, status="failed", error=f"restore {status}") for t in tables]
    log.info(f"  ✓  Restore complete ({duration:.0f}s total)")

    # A table missing from the restore (e.g. created on the source after a reused
    # backup) must fail here: Phase 1 validation only warns on live-table deltas.
    results = []
    for t in tables:
        sc = exact_count(src_client, database, t)
        if not table_exists(tgt_client, database, t):
            results.append(TableResult(table=t, status="failed", source_rows=sc,
                                       duration_sec=duration, error="not in backup — missing on target"))
            log.error(f"  ✗  {t:<40} missing on target after restore (not in the backup?)")
            continue
        tc = exact_count(tgt_client, database, t)
        if tc == 0 and sc > 0:
            results.append(TableResult(table=t, status="failed", source_rows=sc, target_rows=0,
                                       duration_sec=duration, error="restored empty"))
            log.error(f"  ✗  {t:<40} restored with 0 rows, source has {sc:,}")
            continue
        results.append(TableResult(table=t, status="ok", source_rows=sc, target_rows=tc,
                                   duration_sec=duration))
        log.info(f"  ✓  {t:<40} {tc:>12,} rows")
    if any(r.status == "failed" for r in results):
        log.error("  Some tables are missing or empty — take a fresh snapshot with --new-backup.")
    return results

# ── Pre-checks ────────────────────────────────────────────────────────────────

def run_pre_check(service: str, src: ConnCfg, cfg: dict) -> dict:
    log.info("\n[Pre-check] Collecting source baseline...")
    client   = make_client(src)
    database = src.database
    tables   = get_mergetree_tables(client, database)
    tbl_cfg  = cfg.get("tables", {})

    baseline = {
        "collected_at":  datetime.now(timezone.utc).isoformat(),
        "database":      database,
        "tables":        tables,
        "row_counts":    {},
        "max_ts":        {},
        "static_tables": [],
        "velocity":      [],
        "mutations":     [],
    }

    for t in tables:
        try:
            cnt = exact_count(client, database, t)
            baseline["row_counts"][t] = cnt
            log.info(f"  {t:<40} {cnt:>14,} rows")
        except Exception as e:
            baseline["row_counts"][t] = f"ERROR: {e}"
            log.warning(f"  {t:<40} count ERROR: {e}")

        tc = tbl_cfg.get(t, {})
        if tc.get("static"):
            baseline["static_tables"].append(t)
            log.info(f"  {t:<40} STATIC")
        else:
            dc = tc.get("delta_column")
            if dc:
                mts = max_ts_str(client, database, t, dc)
                baseline["max_ts"][t] = mts
                log.info(f"  {t:<40} max({dc}) = {mts}")

    try:
        rows = client.query(f"""
            SELECT table, sum(rows_written) rw
            FROM system.part_log
            WHERE database='{_q(database)}'
              AND event_time >= now() - INTERVAL 1 HOUR
              AND event_type='NewPart'
            GROUP BY table ORDER BY rw DESC LIMIT 10
        """).result_rows
        baseline["velocity"] = [{"table": r[0], "rows_per_hour": r[1]} for r in rows]
    except Exception:
        pass

    muts = active_mutations(client, database)
    baseline["mutations"] = muts
    if muts:
        log.warning(f"  ⚠  {len(muts)} active mutation(s) — must be 0 before migrating")
        for m in muts:
            log.warning(f"     {m['table']}: {m['command'][:80]}")
    else:
        log.info("  ✓  No active mutations")

    return baseline

# ── Table migration worker ────────────────────────────────────────────────────

def migrate_table_worker(
    src:          ConnCfg,
    tgt:          ConnCfg,
    database:     str,
    table:        str,
    delta_col:    Optional[str],
    delta_from:   Optional[str],
    delta_to:     Optional[str],
    is_static:    bool,
    truncate:     bool,
    dry_run:      bool,
    resume_count:     int  = -1,
    idempotent_delete: bool = False,
) -> TableResult:

    start = time.time()
    delta = bool(delta_col and delta_from and not is_static)

    def where() -> str:
        if not delta:
            return ""
        clauses = [f"{delta_col} >= '{delta_from}'"]
        if delta_to:
            clauses.append(f"{delta_col} < '{delta_to}'")
        return "WHERE " + " AND ".join(clauses)

    def sql_log(w):
        return (f"INSERT INTO `{database}`.`{table}`\n"
                f"SELECT * FROM remoteSecure(\n"
                f"    '{src.host}:{src.native_port}',\n"
                f"    '{database}', '{table}',\n"
                f"    '{src.user}', '{_REDACT}'\n)\n{w}")

    def sql_exec(w):
        return (f"INSERT INTO `{database}`.`{table}`\n"
                f"SELECT * FROM remoteSecure(\n"
                f"    '{src.host}:{src.native_port}',\n"
                f"    '{database}', '{table}',\n"
                f"    '{src.user}', '{src.password}'\n)\n{w}")

    w = where()

    if dry_run:
        log.info(f"  [DRY-RUN] {table}  {'(static)' if is_static else ''}")
        log.info(f"    {sql_log(w)[:200]}...")
        return TableResult(table=table, status="skipped")

    ddl_str = ""
    try:
        tgt_client = make_client(tgt)
        src_client = make_client(src)

        # ── Resume check (R1-2) ──────────────────────────────────────────────
        # Compare tgt count vs a FRESH source count, not the pre-check baseline.
        # Pre-check count was recorded before Phase 1 started; source may not
        # have changed but that doesn't mean target was populated.
        if resume_count >= 0 and not truncate and not delta:
            tgt_cnt = exact_count(tgt_client, database, table)
            if tgt_cnt > 0:
                # Take a fresh source count NOW to confirm parity
                fresh_src_cnt = exact_count(src_client, database, table)
                if tgt_cnt == fresh_src_cnt:
                    log.info(f"  ~  {table}  RESUME SKIP — target has {tgt_cnt:,} rows == fresh source count")
                    return TableResult(table=table, status="resumed",
                                       source_rows=fresh_src_cnt, target_rows=tgt_cnt,
                                       duration_sec=time.time()-start)
                elif tgt_cnt > 0:
                    # Partial insert detected — truncate before retry (R2-2)
                    log.warning(f"  ⚠  {table}  partial insert detected: "
                                f"tgt={tgt_cnt:,} vs src={fresh_src_cnt:,} — "
                                f"truncating target table before retry")
                    tgt_client.command(f"TRUNCATE TABLE `{database}`.`{table}`")

        if truncate:
            tgt_client.command(f"TRUNCATE TABLE `{database}`.`{table}`")
            log.info(f"  [TRUNCATE] {table}")

        # Capture DDL for audit trail (R1-6)
        try:
            ddl_str = get_ddl(src_client, database, table)
        except Exception:
            pass

        # Make the delta window idempotent for non-Replacing tables (R8-1).
        # The anchor safety buffer (and any re-run/overlap) re-copies rows Phase 1
        # already moved. ReplacingMergeTree collapses them on merge; plain MergeTree
        # accumulates duplicates. Delete the exact window on target before re-inserting
        # so the copy is replace-not-append.
        if delta and idempotent_delete:
            tgt_client.command(f"DELETE FROM `{database}`.`{table}` {w}")
            log.info(f"  [DEDUP-DELETE] {table}  window cleared before re-insert")

        tgt_client.command(sql_exec(w))
        duration = time.time() - start

        src_cnt = exact_count(src_client, database, table)
        tgt_cnt = exact_count(tgt_client, database, table)
        return TableResult(table=table, status="ok",
                           source_rows=src_cnt, target_rows=tgt_cnt,
                           duration_sec=duration, ddl=ddl_str)

    except Exception as e:
        # On failure in Phase 1: truncate target so re-run starts clean (R2-2)
        if not delta:
            try:
                tgt_client = make_client(tgt)
                tgt_client.command(f"TRUNCATE TABLE `{database}`.`{table}`")
                log.warning(f"  [AUTO-TRUNCATE] {table} — cleaned up after failure, safe to re-run")
            except Exception:
                pass
        return TableResult(table=table, status="failed",
                           duration_sec=time.time()-start, error=str(e), ddl=ddl_str)

# ── Phase 1 ────────────────────────────────────────────────────────────────────

def phase1(service: str, src: ConnCfg, tgt: ConnCfg, cfg: dict,
           truncate: bool, dry_run: bool, skip_validation: bool,
           method: str, new_backup: bool = False,
           confirm_target_host: Optional[str] = None) -> dict:

    ts       = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    database = src.database
    tbl_cfg  = cfg.get("tables", {})
    workers  = cfg["migration"].get("table_workers", 5)

    log_path = setup_logging(service, ts)
    log.info("=" * 60)
    log.info(f"  PHASE 1 — Historical migration")
    log.info(f"  Service  : {service}")
    log.info(f"  Source   : {src.host}  [{database}]")
    log.info(f"  Target   : {tgt.host}  [{tgt.database}]")
    log.info(f"  Method   : {method}")
    if method == "remote_secure":
        log.info(f"  Workers  : {workers}")
    log.info(f"  Log      : {log_path}")
    if dry_run:  log.info("  Mode     : DRY RUN")
    if truncate: log.info("  Mode     : TRUNCATE TARGET before each table")
    log.info("=" * 60)

    guard_swap(src, tgt)

    if method == "backup_restore":
        errs = backup_cfg_errors(backup_cfg(cfg))
        if errs:
            for e in errs:
                log.error(f"  ✗  {e}")
            sys.exit(1)
        state = cfg.get("backup_state", {})
        why_not = ("--new-backup"                       if new_backup else
                   "it is for another database"         if state.get("database") != database else
                   "no anchors were saved with it"      if not state.get("anchors") else
                   "backup storage settings changed"    if state.get("location") != backup_location(backup_cfg(cfg)) else
                   None)
        if state.get("reusable") and why_not:
            log.info(f"  Not reusing the previous backup: {why_not}.")
        state["reusable"] = bool(state.get("reusable")) and why_not is None
        cfg["backup_state"] = state
    reuse_backup = method == "backup_restore" and cfg["backup_state"]["reusable"]

    run = {
        "service": service, "phase": "phase1_historical", "method": method,
        "started_at": ts, "finished_at": None, "status": "running",
        "dry_run": dry_run, "source_host": src.host, "target_host": tgt.host,
        "database": database, "log_file": str(log_path),
        "pre_check": None, "anchors": {}, "tables": [], "mvs": [],
        "validation": [], "summary": {}, "errors": [],
    }

    src_client = make_client(src)
    tgt_client = make_client(tgt)

    # Pre-checks
    pre = run_pre_check(service, src, cfg)
    run["pre_check"] = pre

    if pre["mutations"] and not dry_run:
        log.error("Active mutations found. Resolve before migrating.")
        run["status"] = "aborted_mutations"
        save_run(service, ts, run)
        sys.exit(1)

    # remote_secure truncates on resume/failure; backup_restore only with --truncate-target
    if not dry_run and (method == "remote_secure" or truncate):
        confirm_target_writes(tgt, tgt_client, database,
                              get_mergetree_tables(src_client, database), confirm_target_host)

    # ── Record anchors IMMEDIATELY and save to config (R2-1) ─────────────────
    # Anchors are written to config NOW, before any data moves.
    # If Phase 1 fails, Phase 2 can still find the anchors.
    # A reused backup keeps the anchors recorded just before it was taken,
    # otherwise Phase 2 would skip the rows written between backup and now.
    if reuse_backup:
        anchors = cfg["backup_state"]["anchors"]
        run["anchors"] = anchors
        log.info("\n[Anchors] Reusing anchors recorded with the existing backup "
                 "(pass --new-backup for a fresh snapshot)")
        if not dry_run and cfg.get("anchors") != anchors:
            # Another run replaced them since the backup; put the backup's back
            cfg["anchors"] = anchors
            cfg.pop("dual_write_start", None)
            log.info("  Config anchors restored to the backup's.")
        if not dry_run:
            cfg["phase1_hosts"] = {"source": src.host, "target": tgt.host}
            save_cfg(service, cfg)
    else:
        anchors = {}
        mig     = cfg.get("migration", {})
        buffer_h = mig.get("anchor_safety_buffer_hours", 1)  # R1-4: apply buffer

        for t, tc in tbl_cfg.items():
            if tc.get("static"):
                continue
            dc = tc.get("delta_column")
            if not dc:
                continue
            raw = max_ts_str(src_client, database, t, dc)
            if raw is None:
                # Empty table — use epoch as anchor so Phase 2 doesn't skip it (R1-7)
                log.warning(f"  {t:<40} empty table — anchor set to epoch (will catch all future rows)")
                raw = "1970-01-01 00:00:00"
            anchors[t] = {"delta_column": dc, "anchor_ts": raw,
                          "buffer_hours": buffer_h}
            log.info(f"  {t:<40} anchor = {raw}  (buffer={buffer_h}h)")

        run["anchors"] = anchors

        # Save anchors to config immediately (R2-1) — before any data moves
        if not dry_run:
            cfg["anchors"] = anchors
            cfg["phase1_hosts"] = {"source": src.host, "target": tgt.host}
            # A dual-write start recorded against older anchors no longer applies
            if cfg.pop("dual_write_start", None):
                log.info(f"  Cleared previous dual_write_start (new anchors).")
            # Nor does a backup taken with older anchors (any method records new ones)
            if cfg.get("backup_state", {}).get("reusable"):
                cfg["backup_state"]["reusable"] = False
                log.info(f"  Previous backup no longer reusable (new anchors).")
            save_cfg(service, cfg)
            log.info(f"  Anchors saved to config.")

    tables = get_mergetree_tables(src_client, database)

    if method == "backup_restore":
        results = transfer_backup_restore(service, src, tgt, cfg, run, tables, ts,
                                          truncate, dry_run)
        run["tables"] = [asdict(r) for r in results]
        if run["status"] == "aborted_target_not_empty":
            save_run(service, ts, run)
            sys.exit(1)
    else:
        log.info("\n[Step 1] DDL replication...")
        if not dry_run:
            tgt_client.command(f"CREATE DATABASE IF NOT EXISTS `{_q(database)}`")

        for table in tables:
            ddl = get_ddl(src_client, database, table)
            if table_exists(tgt_client, database, table):
                log.info(f"  [SKIP DDL] {table} — already exists")
                continue
            if not dry_run:
                tgt_client.command(ddl)
                log.info(f"  [CREATE] {table}")
            else:
                log.info(f"  [DRY-RUN CREATE] {table}")

        # Data migration with heartbeat (R3-2)
        log.info(f"\n[Step 2] Data migration ({len(tables)} tables, {workers} workers)...")
        heartbeat  = HeartbeatLogger(interval_sec=60)
        heartbeat.start(f"Phase 1 data migration for {service}")

        pre_counts = pre.get("row_counts", {})
        results: list[TableResult] = []

        try:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futures = {
                    ex.submit(
                        migrate_table_worker,
                        src, tgt, database, t,
                        None, None, None,
                        tbl_cfg.get(t, {}).get("static", False),
                        truncate, dry_run,
                        pre_counts.get(t, -1) if not truncate else -1,
                    ): t for t in tables
                }
                for future in as_completed(futures):
                    t = futures[future]
                    try:
                        r = future.result()
                        results.append(r)
                        if r.status == "ok":
                            log.info(f"  ✓  {t:<40} {r.target_rows:>12,} rows  ({r.duration_sec:.1f}s)")
                        elif r.status in ("skipped", "resumed"):
                            log.info(f"  ~  {t:<40} {r.status}")
                        else:
                            log.error(f"  ✗  {t:<40} FAILED: {r.error}")
                    except Exception as e:
                        results.append(TableResult(table=t, status="failed", error=str(e)))
                        log.error(f"  ✗  {t}  EXCEPTION: {e}")
        finally:
            heartbeat.stop()

        run["tables"] = [asdict(r) for r in results]

        # MVs
        mvs = get_mvs(src_client, database)
        if mvs:
            log.info(f"\n[Step 3] Materialized views ({len(mvs)})...")
            for mv_name, mv_ddl in mvs:
                if table_exists(tgt_client, database, mv_name):
                    log.info(f"  [SKIP MV] {mv_name}")
                    continue
                if not dry_run:
                    tgt_client.command(mv_ddl)
                    log.info(f"  [CREATE MV] {mv_name}")
                else:
                    log.info(f"  [DRY-RUN MV] {mv_name}")
            run["mvs"] = [{"name": n, "ddl": d} for n, d in mvs]

    # Validation — flag live-table deltas as warnings, not hard failures (R1-5)
    val_results = []
    restore_failed = method == "backup_restore" and any(r.status == "failed" for r in results)
    if not skip_validation and not dry_run and not restore_failed:
        log.info("\n[Step 4] Validation...")
        live_tables = {t for t, tc in tbl_cfg.items() if not tc.get("static") and tc.get("delta_column")}
        for t in tables:
            src_cnt = exact_count(src_client, database, t)
            tgt_cnt = exact_count(tgt_client, database, t)
            delta_v = tgt_cnt - src_cnt
            is_live = t in live_tables
            # Live tables may have grown since transfer — treat small delta as warning
            hard_fail = not is_live and delta_v != 0
            warn_only = is_live and delta_v != 0
            status = "ok" if delta_v == 0 else ("warning" if warn_only else "failed")
            vr = {"table": t, "source": src_cnt, "target": tgt_cnt,
                  "delta": delta_v, "is_live": is_live, "status": status}
            val_results.append(vr)
            if status == "ok":
                log.info(f"  ✓  {t:<40} {src_cnt:,}")
            elif status == "warning":
                log.warning(f"  ⚠  {t:<40} src={src_cnt:,}  tgt={tgt_cnt:,}  Δ={delta_v:+,}  (live — expected)")
            else:
                log.error(f"  ✗  {t:<40} src={src_cnt:,}  tgt={tgt_cnt:,}  Δ={delta_v:+,}")
        run["validation"] = val_results

    # Summary
    ok_c   = sum(1 for r in results if r.status in ("ok", "resumed"))
    fail_c = sum(1 for r in results if r.status == "failed")
    failed_names = [r.table for r in results if r.status == "failed"]  # R3-3
    vfail  = sum(1 for v in val_results if v["status"] == "failed")

    run["summary"] = {"ok": ok_c, "failed": fail_c, "validation_fail": vfail,
                      "failed_tables": failed_names}
    run["finished_at"] = datetime.now(timezone.utc).isoformat()
    run["status"]      = "failed" if (fail_c > 0 or vfail > 0) else "ok"

    log.info("\n" + "=" * 60)
    log.info(f"  Tables ok:          {ok_c}")
    log.info(f"  Tables failed:      {fail_c}")
    if failed_names:
        for n in failed_names:
            log.error(f"    ✗  {n}")
    log.info(f"  Validation failed:  {vfail}")
    log.info("=" * 60)

    save_run(service, ts, run)

    if not dry_run and run["status"] == "ok":
        cfg["phase"] = "phase1_complete"
        save_cfg(service, cfg)
        log.info(f"\n  Phase 1 complete. Phase → phase1_complete")
        log.info(f"  Anchors already saved.")
        log.info(f"\n  Next steps:")
        log.info(f"    1. Enable dual-write in your application")
        log.info(f"    2. uv run ch_migrate.py --service {service} --phase2")
    elif run["status"] == "failed":
        log.error("\n  Phase 1 FAILED.")
        if failed_names:
            log.error(f"  Failed tables: {failed_names}")
        if method == "remote_secure":
            log.error(f"  Tables were auto-truncated on failure — safe to re-run as-is.")
            log.error(f"  For a full clean restart: add --truncate-target")
        else:
            log.error(f"  Re-run with --truncate-target (reuses the backup if it completed),")
            log.error(f"  or add --new-backup to take a fresh snapshot.")
        sys.exit(1)

    return run

# ── Phase 2 ────────────────────────────────────────────────────────────────────

def resolve_dual_write_start(cfg: dict, override: Optional[str], now_utc: datetime,
                             dry_run: bool, interactive: bool) -> datetime:
    """
    The point from which every write already reaches BOTH services. Phase 2 copies
    only up to here: rows after it arrived on the target through dual-write, and
    re-copying them would fire target MVs a second time and duplicate rows in
    ReplacingMergeTree tables until merge.

    Erring late is safe (some dual-written rows are re-copied); erring early loses
    rows, so the default is "now" — dual-write was just confirmed to be active.
    """
    if override:
        dws = parse_ts(override)
        if dws > now_utc:
            log.error(f"ABORT: --dual-write-start {override} is in the future (server now "
                      f"{now_utc:%Y-%m-%d %H:%M:%S} UTC). Enable dual-write first.")
            sys.exit(1)
        log.info(f"  Dual-write start: {dws:%Y-%m-%d %H:%M:%S} UTC  (--dual-write-start)")
        return dws
    if cfg.get("dual_write_start"):
        dws = parse_ts(cfg["dual_write_start"])
        log.info(f"  Dual-write start: {dws:%Y-%m-%d %H:%M:%S} UTC  (saved by an earlier Phase 2 run)")
        return dws
    default = now_utc.strftime("%Y-%m-%d %H:%M:%S")
    if interactive and not dry_run:
        print("\n     When were ALL writers dual-writing? (UTC, YYYY-MM-DD HH:MM:SS)")
        print("     Too early loses rows; too late only re-copies some. Enter = now.")
        ans = input(f"     Dual-write start [{default}]: ").strip()
        if ans:
            dws = min(parse_ts(ans), now_utc)
            log.info(f"  Dual-write start: {dws:%Y-%m-%d %H:%M:%S} UTC  (entered)")
            return dws
    elif not dry_run:
        log.warning("  ⚠  No --dual-write-start given — using now. If dual-write started earlier,")
        log.warning("     rows written since then are re-copied (MV double count / temporary")
        log.warning("     Replacing duplicates). Pass --dual-write-start to avoid that.")
    log.info(f"  Dual-write start: {default} UTC  (now)")
    return now_utc

def phase2(service: str, src: ConnCfg, tgt: ConnCfg, cfg: dict,
           dry_run: bool, confirm: bool = False,
           dual_write_start: Optional[str] = None) -> dict:

    anchors  = cfg.get("anchors", {})
    tbl_cfg  = cfg.get("tables",  {})
    mig      = cfg.get("migration", {})
    database = src.database

    window_h  = mig.get("delta_window_hours",  1)
    workers   = mig.get("table_workers",       5)
    buffer_h  = mig.get("anchor_safety_buffer_hours", 1)  # R1-4
    MAX_TABLE_FAILURES = 5   # consecutive failed windows before Phase 2 gives up
    SAFETY_SEC         = 30  # never copy rows newer than server now() − 30s

    if not anchors:
        log.error("No anchors found. Run Phase 1 first.")
        sys.exit(1)

    ts       = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_path = setup_logging(service, ts)

    log.info("=" * 60)
    log.info(f"  PHASE 2 — Delta catch-up")
    log.info(f"  Service       : {service}")
    log.info(f"  Source        : {src.host}  [{database}]")
    log.info(f"  Target        : {tgt.host}  [{tgt.database}]")
    log.info(f"  Window size   : {window_h}h")
    log.info(f"  Anchor buffer : {buffer_h}h")
    log.info(f"  Workers       : {workers}")
    log.info(f"  Transfer      : remoteSecure() (target pulls each window from source)")
    log.info(f"  Log           : {log_path}")
    if dry_run: log.info("  Mode          : DRY RUN")
    log.info("=" * 60)

    guard_swap(src, tgt, cfg)

    # Dual-write confirmation — accept --confirm-dual-write flag for non-interactive use (R3-1)
    if not dry_run and not confirm:
        print("\n  ⚠  Dual-write must be active before running Phase 2.")
        print("     Data written to the source since Phase 1 must flow to BOTH services.")
        print("     Pass --confirm-dual-write to skip this prompt (for scripted/tmux use).")
        ans = input("     Dual-write is active? (yes/no): ").strip().lower()
        if ans != "yes":
            print("  Aborted. Enable dual-write before running Phase 2.")
            sys.exit(0)
    elif confirm:
        log.info("  --confirm-dual-write passed — skipping interactive prompt.")

    # Warn on new tables created after Phase 1 (R2-6)
    src_client = make_client(src)
    tgt_client = make_client(tgt)
    mv_targets = get_mv_targets(src_client, database)
    new_tbls   = new_tables_since_anchors(src_client, database, anchors, tbl_cfg)
    if new_tbls:
        log.warning(f"  ⚠  New tables on source since Phase 1 (not in anchors): {new_tbls}")
        log.warning(f"     These tables exist on source but NOT on target. Run ch_validate.py after cutover.")

    def server_now() -> datetime:
        # Target server clock, as naive UTC — avoids operator clock skew (R1-1)
        epoch = tgt_client.query("SELECT toUnixTimestamp(now())").result_rows[0][0]
        return datetime.fromtimestamp(epoch, timezone.utc).replace(tzinfo=None)

    # Phase 2 closes the gap [anchor − buffer, dual-write start). Everything after
    # the dual-write start is already on the target.
    dws = resolve_dual_write_start(cfg, dual_write_start, server_now(), dry_run,
                                   interactive=not confirm)
    if not dry_run:
        cfg["dual_write_start"] = dws.strftime("%Y-%m-%d %H:%M:%S")
        save_cfg(service, cfg)

    run = {
        "service": service, "phase": "phase2_delta",
        "started_at": ts, "finished_at": None, "status": "running",
        "dry_run": dry_run, "source_host": src.host, "target_host": tgt.host,
        "database": database, "log_file": str(log_path),
        "dual_write_start": dws.strftime("%Y-%m-%d %H:%M:%S"),
        "passes": [], "window_positions": {}, "summary": {},
    }

    # Build per-table window positions, applying anchor safety buffer (R1-4, R1-7)
    static_tables = [t for t, tc in tbl_cfg.items() if tc.get("static")]
    if static_tables:
        log.info(f"\n  Static tables (skipped): {static_tables}")

    table_positions = {}
    for t, anchor_info in anchors.items():
        if tbl_cfg.get(t, {}).get("static"):
            continue
        raw = anchor_info.get("anchor_ts", "1970-01-01 00:00:00")
        dc  = anchor_info["delta_column"]
        try:
            anchor_dt = parse_ts(raw)
            # Apply safety buffer — start catch-up buffer_h hours before anchor
            window_start = anchor_dt - timedelta(hours=buffer_h)
            table_positions[t] = {
                "delta_column": dc,
                "window_from":  window_start,
            }
            log.info(f"  {t:<40} [{window_start:%Y-%m-%d %H:%M:%S} → {dws:%Y-%m-%d %H:%M:%S})  (anchor={raw}, buffer={buffer_h}h)")
        except Exception as e:
            log.warning(f"  Cannot parse anchor for {t}: {e} — skipping")

    if not table_positions:
        log.error("No tables with parseable anchors. Cannot run Phase 2.")
        sys.exit(1)

    # Engine class per table — Replacing variants self-heal overlap; plain MergeTree
    # needs idempotent (delete-before-insert) windows to avoid duplicate accumulation (R8-1).
    replacing_map = {t: is_replacing(tgt_client, database, t) for t in table_positions}
    log.info("\n[Engines] Overlap handling per table:")
    for t, r in replacing_map.items():
        log.info(f"  {t:<40} {'Replacing — dedup handles overlap' if r else 'MergeTree — idempotent window delete'}")

    # Re-inserting a window fires the target's MVs again; deleting the window from
    # the source table doesn't undo what the MV already wrote. The anchor buffer is
    # copied twice (Phase 1 + Phase 2), so MV targets over-count for that period.
    mv_sources = {t: mvs for t, mvs in mv_source_tables(tgt_client, database).items()
                  if t in table_positions}
    if mv_sources and buffer_h > 0:
        log.warning("\n  ⚠  These tables feed materialized views on the target:")
        for t, mvs in mv_sources.items():
            log.warning(f"       {t}  →  {', '.join(mvs)}")
        log.warning(f"     Rows in the {buffer_h}h anchor buffer were already copied by Phase 1,")
        log.warning(f"     so these MVs will count them twice. Either set")
        log.warning(f"     migration.anchor_safety_buffer_hours to 0, or rebuild those MV targets")
        log.warning(f"     for the buffer period after Phase 2.")

    copy_tables = [t for t in table_positions if t not in mv_targets]
    for t in table_positions:
        if t in mv_targets:
            log.info(f"  ~  {t}  MV target — skipped")

    def remaining(t: str) -> float:
        return max(0.0, (dws - table_positions[t]["window_from"]).total_seconds())

    # Enough passes for the largest gap at one window per pass, plus retries
    gap_h      = max((remaining(t) / 3600 for t in copy_tables), default=0)
    MAX_PASSES = int(gap_h / window_h) + 1 + MAX_TABLE_FAILURES * 2 + 100
    total_pass = 0
    failures   = {t: 0 for t in copy_tables}
    gave_up    = []

    # ── KeyboardInterrupt handler — save state before exit (R2-3) ───────────
    interrupted = threading.Event()

    def _handle_interrupt(sig, frame):
        log.warning("\n  Interrupted. Saving run state before exit...")
        interrupted.set()

    signal.signal(signal.SIGINT, _handle_interrupt)
    signal.signal(signal.SIGTERM, _handle_interrupt)

    try:
        while total_pass < MAX_PASSES and not interrupted.is_set():
            pending = [t for t in copy_tables if remaining(t) > 0]
            if not pending:
                log.info(f"\n  ✓  All tables copied up to dual-write start. Phase 2 complete.")
                break

            total_pass += 1
            pass_results = []
            now_utc = server_now()
            cap     = min(dws, now_utc - timedelta(seconds=SAFETY_SEC))
            log.info(f"\n[Pass {total_pass}]  server now={now_utc:%Y-%m-%d %H:%M:%S}  "
                     f"copy up to={cap:%Y-%m-%d %H:%M:%S}")

            # ── Parallel table workers for Phase 2 (R1-3) ───────────────────
            phase2_tasks = []
            for t in pending:
                pos         = table_positions[t]
                dc          = pos["delta_column"]
                window_from = pos["window_from"]
                window_to   = min(window_from + timedelta(hours=window_h), cap)
                if window_from >= window_to:
                    continue   # dual-write start is in the last 30s — wait for it
                wf_str = window_from.strftime("%Y-%m-%d %H:%M:%S")
                wt_str = window_to.strftime("%Y-%m-%d %H:%M:%S")
                phase2_tasks.append((t, dc, wf_str, wt_str, window_to))

            if not dry_run and phase2_tasks:
                with ThreadPoolExecutor(max_workers=workers) as ex:
                    futures2 = {
                        ex.submit(
                            migrate_table_worker,
                            src, tgt, database, t,
                            dc, wf_str, wt_str,
                            False, False, False,
                            idempotent_delete=not replacing_map.get(t, False),
                        ): (t, window_to)
                        for t, dc, wf_str, wt_str, window_to in phase2_tasks
                    }
                    for future in as_completed(futures2):
                        t, window_to = futures2[future]
                        try:
                            r = future.result()
                            pass_results.append(asdict(r))
                            ok = r.status == "ok"
                            err = r.error
                        except Exception as e:
                            ok, err = False, f"EXCEPTION: {e}"
                        if ok:
                            log.info(f"  ✓  {t:<35} {r.target_rows:,} rows  ({r.duration_sec:.1f}s)")
                            # Advance only on success — a failed window is retried next pass
                            table_positions[t]["window_from"] = window_to
                            failures[t] = 0
                        else:
                            failures[t] += 1
                            log.error(f"  ✗  {t}  {err} — failure {failures[t]}/{MAX_TABLE_FAILURES}, "
                                      f"window will be retried")
            elif dry_run:
                for t, dc, wf_str, wt_str, window_to in phase2_tasks:
                    log.info(f"  [DRY-RUN] {t}  [{wf_str} → {wt_str}]")
                    table_positions[t]["window_from"] = window_to

            # Save window positions after every pass (R2-3 / R3-6)
            run["window_positions"] = {
                t: {"delta_column": pos["delta_column"],
                    "window_from": pos["window_from"].strftime("%Y-%m-%d %H:%M:%S")}
                for t, pos in table_positions.items()
            }
            left = {t: int(remaining(t)) for t in copy_tables if remaining(t) > 0}
            for t, sec in left.items():
                log.info(f"  {t:<40} {sec / 3600:.1f}h left to dual-write start")
            run["passes"].append({
                "pass": total_pass, "remaining_sec": left,
                "tables": pass_results,
            })
            save_run(service, ts, run)  # checkpoint after every pass (R2-3)

            gave_up = [t for t, n in failures.items() if n >= MAX_TABLE_FAILURES]
            if gave_up:
                log.error(f"  ✗  {gave_up}: {MAX_TABLE_FAILURES} consecutive failed windows — stopping.")
                break

            if dry_run:
                log.info("  (dry-run — stopping after 1 pass)")
                break

            # Only wait when the 30s safety margin is what stopped us
            if not phase2_tasks and left and not interrupted.is_set():
                log.info(f"  Dual-write start is under {SAFETY_SEC}s old — sleeping {SAFETY_SEC}s...")
                time.sleep(SAFETY_SEC)

    finally:
        # Save final state regardless of how we exit (R2-3)
        left = {t: int(remaining(t)) for t in copy_tables if remaining(t) > 0}
        run["finished_at"] = datetime.now(timezone.utc).isoformat()
        if interrupted.is_set():
            run["status"] = "interrupted"
            log.warning("  Phase 2 interrupted. Window positions saved.")
            log.warning(f"  Re-run Phase 2 to resume — windows will advance from where they left off.")
        elif gave_up:
            run["status"] = "failed"
            run["summary"] = {"total_passes": total_pass, "failed_tables": gave_up}
        elif left and not dry_run:
            run["status"] = "failed"
            log.error(f"  Max passes ({MAX_PASSES}) reached with tables still behind: {list(left)}")
        else:
            run["status"] = "ok"
            run["summary"] = {"total_passes": total_pass,
                              "dual_write_start": dws.strftime("%Y-%m-%d %H:%M:%S")}

        save_run(service, ts, run)
        signal.signal(signal.SIGINT,  signal.SIG_DFL)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)

    if run["status"] == "ok" and not dry_run:
        cfg["phase"] = "ready_for_cutover"
        save_cfg(service, cfg)
        log.info(f"\n  Phase 2 complete. Phase → ready_for_cutover")
        log.info(f"\n  Next:")
        log.info(f"    uv run ch_validate.py --service {service}")
        log.info(f"    (switch application writes to the target service)")
        log.info(f"    uv run ch_migrate.py --service {service} --verify-cutover")
    elif run["status"] == "failed":
        sys.exit(1)

    return run

# ── Cutover verification ───────────────────────────────────────────────────────

def verify_cutover(service: str, src: ConnCfg, tgt: ConnCfg, cfg: dict) -> None:
    tbl_cfg  = cfg.get("tables", {})
    database = src.database
    ts       = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_path = setup_logging(service, ts)

    log.info("=" * 60)
    log.info(f"  CUTOVER VERIFICATION  —  {service}")
    log.info("=" * 60)
    guard_swap(src, tgt, cfg)

    src_client = make_client(src)
    tgt_client = make_client(tgt)
    tables     = get_mergetree_tables(src_client, database)
    issues     = []

    log.info("\n[1] Target receiving new writes? (last 5 min)")
    for t, tc in tbl_cfg.items():
        dc = tc.get("delta_column")
        if not dc or tc.get("static"):
            continue
        try:
            rows_5m, latest = tgt_client.query(f"""
                SELECT count(), max({dc}) FROM `{_q(database)}`.`{_q(t)}`
                WHERE {dc} >= now() - INTERVAL 5 MINUTE
            """).result_rows[0]
            rate = rows_5m / 5.0
            if rows_5m > 0:
                log.info(f"  ✓  {t}  {rows_5m:,} rows / 5min  ({rate:.1f}/min)")
            else:
                log.warning(f"  ⚠  {t}  0 rows in last 5min — target may not be receiving writes yet")
                issues.append(f"{t}: 0 rows on target in last 5 min")
        except Exception as e:
            log.warning(f"  ?  {t}: {e}")

    log.info("\n[2] Source frozen?")
    for t, tc in tbl_cfg.items():
        dc = tc.get("delta_column")
        if not dc or tc.get("static"):
            continue
        lag = server_lag_seconds(src_client, database, t, dc)
        if lag is not None and lag > 120:
            log.info(f"  ✓  {t}  frozen — {lag}s since last write")
        elif lag is not None:
            log.warning(f"  ⚠  {t}  {lag}s lag — source may still be active")
            issues.append(f"{t}: source still receiving writes ({lag}s)")

    # Post-cutover the target keeps growing and the source doesn't, so compare
    # only rows up to the source's final timestamp (the cutover point).
    # ReplacingMergeTree tables hold overlap duplicates on the target until they
    # merge, so count them with FINAL (logical rows) on both sides.
    log.info("\n[3] Row count parity (up to cutover point for live tables)")
    for t in tables:
        try:
            dc = tbl_cfg.get(t, {}).get("delta_column")
            cut = None
            if dc and not tbl_cfg.get(t, {}).get("static"):
                cut = max_ts_str(src_client, database, t, dc)
            fin = " FINAL" if is_replacing(tgt_client, database, t) else ""

            def cnt(client, where=""):
                return client.query(
                    f"SELECT count() FROM `{database}`.`{t}`{fin} {where}").result_rows[0][0]

            if cut:
                w     = f"WHERE {dc} <= '{_q(cut)}'"
                sc    = cnt(src_client, w)
                tc2   = cnt(tgt_client, w)
                after = cnt(tgt_client, f"WHERE {dc} > '{_q(cut)}'")
            else:
                sc, tc2, after = cnt(src_client), cnt(tgt_client), 0
            d   = tc2 - sc
            pct = abs(d) / max(sc, 1) * 100
            suffix = f"  (+{after:,} post-cutover rows on target, cutover={cut})" if cut else ""
            if pct < 0.01:
                log.info(f"  ✓  {t:<40} {sc:,}{suffix}")
            else:
                log.warning(f"  ⚠  {t:<40} src={sc:,} tgt={tc2:,} Δ={d:+,} ({pct:.2f}%){suffix}")
                issues.append(f"{t}: row count delta {pct:.2f}% up to cutover point")
        except Exception as e:
            # A parity check that didn't run is not a pass
            log.error(f"  ✗  {t}: parity check failed — {e}")
            issues.append(f"{t}: parity check error: {e}")

    # Save cutover verification run record (R2-5)
    cutover_run = {
        "service": service, "phase": "cutover_verification",
        "started_at": ts, "finished_at": datetime.now(timezone.utc).isoformat(),
        "source_host": src.host, "target_host": tgt.host,
        "database": database, "log_file": str(log_path),
        "issues": issues,
        "status": "ok" if not issues else "failed",
    }
    save_run(service, ts, cutover_run)

    log.info("\n" + "=" * 60)
    if issues:
        log.warning(f"  {len(issues)} issue(s):")
        for i in issues:
            log.warning(f"    • {i}")
    else:
        log.info("  ✓  All cutover checks passed")
        cfg["phase"] = "cutover_complete"
        save_cfg(service, cfg)
        log.info(f"  Phase → cutover_complete")
    log.info("=" * 60)

# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser(
        description="ClickHouse Cloud service-to-service migration runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("--service",            required=True)
    p.add_argument("--phase2",             action="store_true")
    p.add_argument("--pre-check",          action="store_true")
    p.add_argument("--verify-cutover",     action="store_true")
    p.add_argument("--truncate-target",    action="store_true")
    p.add_argument("--skip-validation",    action="store_true")
    p.add_argument("--dry-run",            action="store_true")
    p.add_argument("--verbose",            action="store_true")
    p.add_argument("--list-runs",          action="store_true")
    p.add_argument("--confirm-dual-write", action="store_true",
                   help="Skip the interactive dual-write prompt (for tmux/nohup use)")
    p.add_argument("--method", choices=METHODS,
                   help="Phase 1 transfer method (overrides migration.method in config)")
    p.add_argument("--new-backup", action="store_true",
                   help="backup_restore: take a fresh backup instead of reusing the last one")
    p.add_argument("--confirm-target-host", metavar="HOST",
                   help="Phase 1: confirm the target hostname when the target already has data "
                        "(required for non-interactive runs that may truncate it)")
    p.add_argument("--dual-write-start", metavar="'YYYY-MM-DD HH:MM:SS'",
                   help="Phase 2: UTC time from which ALL writers were dual-writing. "
                        "Phase 2 copies up to here. Default: now (saved for re-runs).")
    args = p.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if args.list_runs:
        list_runs(args.service)
        return

    cfg = load_cfg(args.service)
    src = conn_cfg(cfg, "source")
    tgt = conn_cfg(cfg, "target")

    if args.pre_check:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        setup_logging(args.service, ts)
        pre = run_pre_check(args.service, src, cfg)
        save_run(args.service, ts, {"phase": "pre_check_only", "pre_check": pre,
                                    "started_at": ts, "status": "ok"})
        return

    if args.verify_cutover:
        verify_cutover(args.service, src, tgt, cfg)
        return

    if args.phase2:
        phase2(args.service, src, tgt, cfg,
               dry_run=args.dry_run,
               confirm=args.confirm_dual_write,
               dual_write_start=args.dual_write_start)
        return

    method = args.method or cfg.get("migration", {}).get("method", "remote_secure")
    if method not in METHODS:
        print(f"ERROR: migration.method must be one of {METHODS} (got '{method}')")
        sys.exit(1)
    phase1(args.service, src, tgt, cfg,
           truncate=args.truncate_target,
           dry_run=args.dry_run,
           skip_validation=args.skip_validation,
           method=method,
           new_backup=args.new_backup,
           confirm_target_host=args.confirm_target_host)

if __name__ == "__main__":
    main()
