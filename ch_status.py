#!/usr/bin/env python3
"""
ch_status.py — Single-command overview of all services.

Shows where every service stands in the migration lifecycle.
No connections made — reads local config and run files only.

Usage:
    uv run ch_status.py              # all services
    uv run ch_status.py alpha        # one service with full detail
    uv run ch_status.py alpha --logs # show recent log files too
"""

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

_BASE        = Path(__file__).parent
SERVICES_DIR = _BASE / "services"
RUNS_DIR     = _BASE / "runs"
LOGS_DIR     = _BASE / "logs"

PHASE_ORDER = [
    "setup", "phase1_ready", "phase1_running", "phase1_complete",
    "phase2_ready", "phase2_running", "ready_for_cutover", "cutover_complete",
]
PHASE_NEXT = {
    "setup":              "Run: uv run ch_migrate.py --service {s} --pre-check",
    "phase1_ready":       "Run: uv run ch_migrate.py --service {s} --dry-run",
    "phase1_complete":    "Enable dual-write → uv run ch_migrate.py --service {s} --phase2",
    "phase2_running":     "Run: uv run ch_migrate.py --service {s} --phase2 (or in progress)",
    "ready_for_cutover":  "Run: uv run ch_validate.py --service {s}  then switch writes",
    "cutover_complete":   "✓ Migration complete. Decommission the source service after 72h.",
}

BGREEN = "\033[42;30m"; BYELLOW = "\033[43;30m"; BRED = "\033[41;37m"
GRN = "\033[32m"; YLW = "\033[33m"; RED = "\033[31m"; BLD = "\033[1m"; RST = "\033[0m"

def phase_colour(phase: str) -> str:
    if phase == "cutover_complete":  return f"{GRN}{phase}{RST}"
    if phase in ("ready_for_cutover", "phase1_complete"): return f"{YLW}{phase}{RST}"
    if "failed" in phase:            return f"{RED}{phase}{RST}"
    return phase

def load_service(name: str) -> dict:
    p = SERVICES_DIR / f"{name}.json"
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text())
    except Exception:
        return {}

def latest_run(service: str) -> dict:
    runs = sorted(RUNS_DIR.glob(f"{service}_*.json"), reverse=True)
    for r in runs:
        try:
            return json.loads(r.read_text()), r
        except Exception:
            pass
    return {}, None

def latest_validate(service: str) -> dict:
    runs = sorted(RUNS_DIR.glob(f"{service}_validate_*.json"), reverse=True)
    for r in runs:
        try:
            return json.loads(r.read_text()), r
        except Exception:
            pass
    return {}, None

def all_services() -> list[str]:
    return sorted(p.stem for p in SERVICES_DIR.glob("*.json"))

def format_ts(ts: str) -> str:
    if not ts: return "—"
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        now = datetime.now(timezone.utc)
        diff = now - dt
        h = int(diff.total_seconds() // 3600)
        m = int((diff.total_seconds() % 3600) // 60)
        if h > 48:  return f"{h//24}d ago"
        if h > 0:   return f"{h}h {m}m ago"
        return f"{m}m ago"
    except Exception:
        return ts[:16]

# ── Summary view ──────────────────────────────────────────────────────────────

def show_all() -> None:
    services = all_services()
    if not services:
        print("No services configured. Run: uv run ch_setup.py --service <name>")
        return

    print(f"\n{BLD}{'Service':<20} {'Phase':<25} {'Last Run':<18} {'Last Validate':<18} {'Tables':<8} {'Next step'}{RST}")
    print("─" * 120)

    for s in services:
        cfg           = load_service(s)
        phase         = cfg.get("phase", "setup")
        run, run_path = latest_run(s)
        val, val_path = latest_validate(s)

        run_ts   = format_ts(run.get("started_at", ""))
        val_ts   = format_ts(val.get("started_at", "")) if val else "—"
        run_status = run.get("status", "")
        val_status = val.get("status", "") if val else ""

        tables   = len(cfg.get("tables", {}))
        next_step = PHASE_NEXT.get(phase, "").format(s=s)

        # Colour the status indicators
        rs = f" {GRN}✓{RST}" if run_status == "ok" else (f" {RED}✗{RST}" if run_status == "failed" else "")
        vs = f" {GRN}✓{RST}" if val_status == "ok" else (f" {RED}✗{RST}" if val_status == "failed" else "")

        print(f"  {s:<18} {phase_colour(phase):<25} {run_ts+rs:<20} {val_ts+vs:<20} {tables:<8} {next_step[:45]}")

    print()

# ── Detail view ───────────────────────────────────────────────────────────────

def show_detail(service: str, show_logs: bool) -> None:
    cfg = load_service(service)
    if not cfg:
        print(f"No config for '{service}'.")
        sys.exit(1)

    phase = cfg.get("phase", "setup")
    mig   = cfg.get("migration", {})
    tbls  = cfg.get("tables", {})
    anchors = cfg.get("anchors", {})

    print(f"\n{BLD}{'='*60}")
    print(f"  Service: {service}")
    print(f"{'='*60}{RST}")

    print(f"\n  Phase:    {phase_colour(phase)}")
    print(f"  Source:   {cfg.get('source',{}).get('host','?')}")
    print(f"  Target:   {cfg.get('target',{}).get('host','?')}")
    print(f"  Database: {cfg.get('source',{}).get('database','default')}")
    print(f"  Method:   {mig.get('method', 'remote_secure')}")

    print(f"\n  {BLD}Tables ({len(tbls)}):{RST}")
    for t, tc in sorted(tbls.items()):
        dc      = tc.get("delta_column", "—")
        static  = tc.get("static", False)
        anchor  = anchors.get(t, {}).get("anchor_ts", "—") if not static else "N/A (static)"
        tag     = f"{YLW}STATIC{RST}" if static else f"delta_col={dc}"
        print(f"    {t:<35} {tag:<30} anchor={anchor}")

    # Last N runs
    runs = sorted(RUNS_DIR.glob(f"{service}_*.json"), reverse=True)[:8]
    if runs:
        print(f"\n  {BLD}Recent runs:{RST}")
        for r in runs:
            try:
                rd     = json.loads(r.read_text())
                status = rd.get("status", "?")
                phase2 = rd.get("phase", "?")
                ts     = format_ts(rd.get("started_at", ""))
                sym    = f"{GRN}✓{RST}" if status == "ok" else (f"{RED}✗{RST}" if status == "failed" else "·")
                print(f"    {sym}  {r.name:<50} {phase2:<25} {ts}")
            except Exception:
                print(f"    ·  {r.name}  (unreadable)")

    # Last validation
    val, val_path = latest_validate(service)
    if val:
        print(f"\n  {BLD}Last validation: {val_path.name}{RST}")
        errs = val.get("errors", [])
        if errs:
            print(f"    {RED}FAILED — {len(errs)} issue(s):{RST}")
            for e in errs:
                print(f"      • {e}")
        else:
            print(f"    {GRN}PASSED{RST}  ({format_ts(val.get('started_at',''))})")

    # Log files
    if show_logs:
        logs = sorted(LOGS_DIR.glob(f"{service}_*.log"), reverse=True)[:5]
        if logs:
            print(f"\n  {BLD}Recent logs:{RST}")
            for l in logs:
                print(f"    {l}")

    next_step = PHASE_NEXT.get(phase, "").format(s=service)
    if next_step:
        print(f"\n  {BLD}Next step:{RST}  {next_step}")

    print()

# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser(description="ClickHouse migration status overview")
    p.add_argument("service", nargs="?", help="Service name for detailed view")
    p.add_argument("--logs", action="store_true", help="Show log file paths")
    args = p.parse_args()

    if args.service:
        show_detail(args.service, show_logs=args.logs)
    else:
        show_all()

if __name__ == "__main__":
    main()
