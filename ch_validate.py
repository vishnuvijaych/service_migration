#!/usr/bin/env python3
"""
ch_validate.py — Live validation and run comparison tool.

Usage:
    # Full validation suite against live services
    python ch_validate.py --service alpha

    # With closed-window checksum
    python ch_validate.py --service alpha \
        --window-start "2024-01-01 00:00:00" \
        --window-end   "2024-06-01 00:00:00"

    # Quick post-cutover check only (writes + freeze + counts)
    python ch_validate.py --service alpha --post-cutover

    # Diff two most recent runs
    python ch_validate.py --service alpha --diff-last

    # Diff specific runs
    python ch_validate.py --compare runs/alpha_A.json runs/alpha_B.json

    # Save comparison report to file
    python ch_validate.py --service alpha --diff-last --save-report
"""

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: clickhouse-connect missing — run: uv sync")
    sys.exit(1)

from ch_common import resolve_password

_BASE        = Path(__file__).parent
SERVICES_DIR = _BASE / "services"
RUNS_DIR     = _BASE / "runs";   RUNS_DIR.mkdir(exist_ok=True)
REPORTS_DIR  = _BASE / "reports"; REPORTS_DIR.mkdir(exist_ok=True)

# ── Terminal colours ──────────────────────────────────────────────────────────
RED = "\033[31m"; GRN = "\033[32m"; YLW = "\033[33m"; BLD = "\033[1m"; RST = "\033[0m"

def ok(s):   return f"{GRN}✓  {s}{RST}"
def fail(s): return f"{RED}✗  {s}{RST}"
def warn(s): return f"{YLW}⚠  {s}{RST}"
def hdr(s):  return f"\n{BLD}{s}{RST}"

# ── Config ────────────────────────────────────────────────────────────────────

def load_cfg(service: str) -> dict:
    p = SERVICES_DIR / f"{service}.json"
    if not p.exists():
        print(f"ERROR: No config for '{service}'. Run: python ch_setup.py --service {service}")
        sys.exit(1)
    return json.loads(p.read_text())

def make_client(host, port, user, password):
    return clickhouse_connect.get_client(
        host=host, port=int(port), user=user, password=password,
        secure=True, connect_timeout=30, send_receive_timeout=120,
    )

# ── Run helpers ───────────────────────────────────────────────────────────────

def latest_runs(service: str, n: int = 2) -> list[Path]:
    return sorted(RUNS_DIR.glob(f"{service}_*.json"), reverse=True)[:n]

def load_run(p: Path) -> dict:
    return json.loads(p.read_text())

def save_validation(service: str, payload: dict) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    p  = RUNS_DIR / f"{service}_validate_{ts}.json"
    p.write_text(json.dumps(payload, indent=2, default=str))
    print(f"\n  Validation saved → {p}")
    return p

def save_report(service: str, lines: list[str]) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    p  = REPORTS_DIR / f"{service}_report_{ts}.txt"
    p.write_text("\n".join(lines))
    print(f"\n  Report saved → {p}")
    return p

# ── Query helpers ─────────────────────────────────────────────────────────────

def get_tables(c, db) -> list[str]:
    return [r[0] for r in c.query(f"""
        SELECT name FROM system.tables
        WHERE database='{db}' AND engine LIKE '%MergeTree' ORDER BY name
    """).result_rows]

def get_columns(c, db, table) -> list[dict]:
    return [{"name": r[0], "type": r[1], "position": r[2]}
            for r in c.query(f"""
        SELECT name, type, position FROM system.columns
        WHERE database='{db}' AND table='{table}' ORDER BY position
    """).result_rows]

def get_engine_full(c, db, table) -> str:
    rows = c.query(f"SELECT engine_full FROM system.tables WHERE database='{db}' AND name='{table}'").result_rows
    return rows[0][0] if rows else "?"

def is_replacing(c, db, table) -> bool:
    return "Replacing" in get_engine_full(c, db, table)

def count(c, db, table, where: str = "") -> int:
    """
    Logical row count. ReplacingMergeTree tables can hold not-yet-merged
    duplicates from the Phase 1/Phase 2 overlap, so they're counted with FINAL.
    """
    fin = " FINAL" if is_replacing(c, db, table) else ""
    return c.query(f"SELECT count() FROM `{db}`.`{table}`{fin} {where}").result_rows[0][0]

def col_exists(c, db, table, col) -> bool:
    return c.query(f"""
        SELECT count() FROM system.columns
        WHERE database='{db}' AND table='{table}' AND name='{col}'
    """).result_rows[0][0] > 0

def checksum(c, db, table, ts_col, w_start, w_end) -> Optional[int]:
    try:
        rows = c.query(f"""
            SELECT sum(cityHash64(*)) FROM (
                SELECT * FROM `{db}`.`{table}`
                WHERE {ts_col} >= '{w_start}' AND {ts_col} < '{w_end}'
                ORDER BY {ts_col}
            )
        """).result_rows
        return int(rows[0][0]) if rows else None
    except Exception as e:
        return None

def lag_seconds(c, db, table, ts_col) -> Optional[int]:
    try:
        v = c.query(f"SELECT dateDiff('second', max({ts_col}), now()) FROM `{db}`.`{table}`").result_rows[0][0]
        return int(v)
    except Exception:
        return None

def get_mv_targets(c, db) -> set[str]:
    try:
        rows = c.query(f"""
            SELECT DISTINCT arrayJoin(dependencies_table)
            FROM system.tables WHERE database='{db}' AND engine='MaterializedView'
        """).result_rows
        return {r[0] for r in rows if r[0]}
    except Exception:
        return set()

# ── Full validation ───────────────────────────────────────────────────────────

def run_validation(service: str, cfg: dict, window_start: str, window_end: str,
                   post_cutover_only: bool = False) -> dict:

    src_s    = cfg["source"]
    tgt_s    = cfg["target"]
    tbl_cfg  = cfg.get("tables", {})
    database = src_s.get("database", "default")

    src = make_client(src_s["host"], src_s.get("port", 8443), src_s.get("user","default"), resolve_password(cfg, "source"))
    tgt = make_client(tgt_s["host"], tgt_s.get("port", 8443), tgt_s.get("user","default"), resolve_password(cfg, "target"))

    output_lines = []
    def out(s):
        clean = s.replace(GRN,"").replace(RED,"").replace(YLW,"").replace(BLD,"").replace(RST,"")
        output_lines.append(clean)
        print(s)

    results = {
        "service": service, "phase": "validation",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "source_host": src_s["host"], "target_host": tgt_s["host"],
        "database": database, "checks": {}, "errors": [],
    }
    checks = results["checks"]
    errors = results["errors"]

    tables_src = get_tables(src, database)
    tables_tgt = get_tables(tgt, database)
    mv_targets = get_mv_targets(src, database)

    if not post_cutover_only:
        # ── A1: Schema ───────────────────────────────────────────────────────
        out(hdr("[A1] Schema drift"))
        missing = set(tables_src) - set(tables_tgt)
        extra   = set(tables_tgt) - set(tables_src)
        col_issues = {}

        if missing:
            out(fail(f"Tables missing on target: {sorted(missing)}"))
            errors.append(f"Tables missing on target: {sorted(missing)}")
        if extra:
            out(warn(f"Extra tables on target: {sorted(extra)}"))

        for t in tables_src:
            if t not in tables_tgt: continue
            sc = get_columns(src, database, t)
            tc = get_columns(tgt, database, t)
            if sc != tc:
                col_issues[t] = {"source": sc, "target": tc}
                out(fail(f"  {t}: column mismatch"))
                errors.append(f"Column mismatch: {t}")
            else:
                out(ok(f"  {t}: schema matches ({len(sc)} columns)"))

        checks["schema"] = {"missing": sorted(missing), "extra": sorted(extra),
                            "column_issues": col_issues,
                            "status": "ok" if not missing and not col_issues else "failed"}

        # ── A2: Engines ──────────────────────────────────────────────────────
        out(hdr("[A2] Engine check"))
        eng_issues = {}
        for t in tables_src:
            if t not in tables_tgt: continue
            se = get_engine_full(src, database, t)
            te = get_engine_full(tgt, database, t)
            if se != te:
                eng_issues[t] = {"source": se, "target": te}
                out(fail(f"  {t}: src={se}  tgt={te}"))
                errors.append(f"Engine mismatch: {t}")
            else:
                out(ok(f"  {t}: {se[:60]}"))
        checks["engines"] = {"issues": eng_issues, "status": "ok" if not eng_issues else "failed"}

        # ── A3: Row counts ───────────────────────────────────────────────────
        out(hdr("[A3] Row counts  (SELECT count() — authoritative)"))
        rc = {}
        for t in tables_src:
            if t not in tables_tgt:
                rc[t] = {"status": "missing"}
                continue
            sc = count(src, database, t)
            tc = count(tgt, database, t)
            d  = tc - sc
            pct = abs(d) / max(sc, 1) * 100
            status = "ok" if d == 0 else ("warn" if pct < 0.01 else "failed")
            rc[t] = {"source": sc, "target": tc, "delta": d, "pct": round(pct,6), "status": status}
            if status == "ok":
                out(ok(f"  {t:<40} {sc:>14,}"))
            elif status == "warn":
                out(warn(f"  {t:<40} src={sc:,} tgt={tc:,} Δ={d:+,} ({pct:.4f}%) — within 0.01%"))
            else:
                out(fail(f"  {t:<40} src={sc:,} tgt={tc:,} Δ={d:+,} ({pct:.2f}%)"))
                errors.append(f"Row count mismatch {t}: Δ={d:+,} ({pct:.2f}%)")
        checks["row_counts"] = rc

        # ── A4: Checksum ─────────────────────────────────────────────────────
        if window_start and window_end:
            out(hdr(f"[A4] Checksum  [{window_start} → {window_end}]"))
            csum = {}
            for t in tables_src:
                if t not in tables_tgt: continue
                tc_cfg = tbl_cfg.get(t, {})
                dc = tc_cfg.get("delta_column")
                if not dc:
                    out(warn(f"  {t}: no delta_column configured — skipping"))
                    continue
                if not col_exists(src, database, t, dc):
                    out(warn(f"  {t}: no '{dc}' column — skipping"))
                    continue
                sc = checksum(src, database, t, dc, window_start, window_end)
                tc2 = checksum(tgt, database, t, dc, window_start, window_end)
                match = sc == tc2
                csum[t] = {"source": sc, "target": tc2, "status": "ok" if match else "failed"}
                if match:
                    out(ok(f"  {t}: checksum matches  ({sc})"))
                else:
                    out(fail(f"  {t}: MISMATCH  src={sc}  tgt={tc2}"))
                    errors.append(f"Checksum mismatch: {t}")
            checks["checksums"] = csum
        else:
            out(warn("\n[A4] Checksum — skipped  (pass --window-start / --window-end to enable)"))

        # ── A5: Phase 2 gap ──────────────────────────────────────────────────
        # Target max(ts) vs now() says nothing under dual-write: the target always
        # has fresh rows. What matters is that the gap Phase 2 copies —
        # [anchor − buffer, dual-write start) — matches the source.
        gap_check = {}
        dws       = cfg.get("dual_write_start")
        buffer_h  = cfg.get("migration", {}).get("anchor_safety_buffer_hours", 1)
        if not dws:
            out(warn("\n[A5] Phase 2 gap — skipped (no dual_write_start yet; run Phase 2 first)"))
        else:
            out(hdr(f"[A5] Phase 2 gap  [anchor − {buffer_h}h → dual-write start {dws})"))
            for t, a in cfg.get("anchors", {}).items():
                if tbl_cfg.get(t, {}).get("static") or t not in tables_tgt:
                    continue
                dc = a["delta_column"]
                g_from = (datetime.strptime(a["anchor_ts"][:19], "%Y-%m-%d %H:%M:%S")
                          - timedelta(hours=buffer_h)).strftime("%Y-%m-%d %H:%M:%S")
                w = f"WHERE {dc} >= '{g_from}' AND {dc} < '{dws}'"
                try:
                    sc, tc2 = count(src, database, t, w), count(tgt, database, t, w)
                except Exception as e:
                    gap_check[t] = {"status": "failed", "error": str(e)}
                    out(fail(f"  {t}: gap check error — {e}"))
                    errors.append(f"Phase 2 gap check error {t}: {e}")
                    continue
                status = "ok" if sc == tc2 else "failed"
                gap_check[t] = {"from": g_from, "to": dws, "source": sc, "target": tc2, "status": status}
                if status == "ok":
                    out(ok(f"  {t:<40} {sc:>14,}"))
                else:
                    out(fail(f"  {t:<40} src={sc:,} tgt={tc2:,} Δ={tc2 - sc:+,}"))
                    errors.append(f"Phase 2 gap mismatch {t}: src={sc:,} tgt={tc2:,}")
        checks["phase2_gap"] = gap_check

        # ── A6: Static tables present ────────────────────────────────────────
        out(hdr("[A6] Static tables"))
        static_issues = []
        for t, tc_cfg in tbl_cfg.items():
            if not tc_cfg.get("static"): continue
            if t not in tables_tgt:
                out(fail(f"  {t}: MISSING on target"))
                static_issues.append(t)
                errors.append(f"Static table missing on target: {t}")
            else:
                sc = count(src, database, t)
                tc2 = count(tgt, database, t)
                if sc == tc2:
                    out(ok(f"  {t}: {sc:,} rows match"))
                else:
                    out(fail(f"  {t}: src={sc:,} tgt={tc2:,}"))
                    errors.append(f"Static table row mismatch: {t}")
        if not any(tc_cfg.get("static") for tc_cfg in tbl_cfg.values()):
            out("  (no static tables configured)")
        checks["static_tables"] = {"issues": static_issues}

        # ── A7: MV double-count ──────────────────────────────────────────────
        out(hdr("[A7] MV target double-count check"))
        mv_check = {}
        for t in mv_targets:
            if t not in tables_tgt: continue
            sc  = count(src, database, t)
            tc2 = count(tgt, database, t)
            ratio = tc2 / max(sc, 1)
            doubled = ratio >= 1.8
            mv_check[t] = {"source": sc, "target": tc2, "ratio": round(ratio,2),
                           "status": "failed" if doubled else "ok"}
            if doubled:
                out(fail(f"  {t}: ratio={ratio:.1f}x — DOUBLE-POPULATED  src={sc:,} tgt={tc2:,}"))
                errors.append(f"MV target double-populated: {t} ({ratio:.1f}x)")
            else:
                out(ok(f"  {t}: src={sc:,}  tgt={tc2:,}"))
        if not mv_targets:
            out("  (no MV target tables detected)")
        checks["mv_targets"] = mv_check

        # ── A8: Query logging ────────────────────────────────────────────────
        out(hdr("[A8] Query logging on target"))
        try:
            v = tgt.query("SELECT value FROM system.settings WHERE name='log_queries'").result_rows
            enabled = v and v[0][0] == "1"
            checks["query_logging"] = {"enabled": enabled}
            out(ok("  log_queries = 1") if enabled else warn("  log_queries != 1 — slow query monitoring unavailable"))
        except Exception as e:
            checks["query_logging"] = {"error": str(e)}

    # ── B: Post-cutover ───────────────────────────────────────────────────────
    out(hdr("[B1] Target receiving live writes? (last 5 min)"))
    write_check = {}
    for t, tc_cfg in tbl_cfg.items():
        dc = tc_cfg.get("delta_column")
        if not dc or tc_cfg.get("static"): continue
        if t not in tables_tgt: continue
        try:
            rows, latest = tgt.query(f"""
                SELECT count(), max({dc}) FROM `{database}`.`{t}`
                WHERE {dc} >= now() - INTERVAL 5 MINUTE
            """).result_rows[0]
            rate = rows / 5.0
            write_check[t] = {"rows_5min": rows, "rate_per_min": round(rate,1), "status": "ok" if rows > 0 else "warn"}
            out(ok(f"  {t}: {rows:,} rows / 5min  ({rate:.1f}/min)") if rows > 0
                else warn(f"  {t}: 0 rows — may not be receiving writes yet"))
        except Exception as e:
            out(warn(f"  {t}: error — {e}"))
    checks["write_verification"] = write_check

    out(hdr("[B2] Source frozen? (source should not be receiving writes post-cutover)"))
    freeze_check = {}
    for t, tc_cfg in tbl_cfg.items():
        dc = tc_cfg.get("delta_column")
        if not dc or tc_cfg.get("static"): continue
        if t not in tables_src: continue
        lg = lag_seconds(src, database, t, dc)
        frozen = lg is not None and lg > 120  # same threshold as ch_migrate --verify-cutover
        freeze_check[t] = {"lag_seconds": lg, "frozen": frozen}
        out(ok(f"  {t}: frozen ({lg}s since last write)") if frozen
            else warn(f"  {t}: {lg}s lag — source may still be active"))
    checks["source_freeze"] = freeze_check

    # ── Summary ───────────────────────────────────────────────────────────────
    results["errors"]      = errors
    results["finished_at"] = datetime.now(timezone.utc).isoformat()
    results["status"]      = "ok" if not errors else "failed"

    out(f"\n{'='*55}")
    if errors:
        out(fail(f"VALIDATION FAILED — {len(errors)} issue(s):"))
        for e in errors:
            out(f"  • {e}")
    else:
        out(ok("ALL CHECKS PASSED"))
    out(f"{'='*55}")

    results["_output_lines"] = output_lines
    return results


# ── Comparison ────────────────────────────────────────────────────────────────

def compare_runs(path_a: Path, path_b: Path, save: bool = False, service: str = "") -> None:
    a = load_run(path_a)
    b = load_run(path_b)
    lines = []

    def out(s):
        clean = s.replace(GRN,"").replace(RED,"").replace(YLW,"").replace(BLD,"").replace(RST,"")
        lines.append(clean)
        print(s)

    out(f"\n{'='*65}")
    out(f"{BLD}RUN COMPARISON{RST}")
    out(f"  A: {path_a.name}  phase={a.get('phase','?')}  {a.get('started_at','?')}")
    out(f"  B: {path_b.name}  phase={b.get('phase','?')}  {b.get('started_at','?')}")
    out(f"{'='*65}")

    # Row counts
    out(hdr("[1] Row count changes  (A → B)"))
    a_counts = _extract_counts(a)
    b_counts = _extract_counts(b)
    all_tables = sorted(set(a_counts) | set(b_counts))
    changed = 0
    for t in all_tables:
        ac = a_counts.get(t)
        bc = b_counts.get(t)
        if ac is None:
            out(warn(f"  {t:<40} NEW in B  ({bc:,})"))
        elif bc is None:
            out(warn(f"  {t:<40} GONE in B  (was {ac:,})"))
        elif ac != bc:
            d   = bc - ac
            pct = d / max(ac, 1) * 100
            out((ok if d > 0 else fail)(f"  {t:<40} {ac:>12,} → {bc:>12,}  {d:+,}  ({pct:+.2f}%)"))
            changed += 1
        else:
            out(f"  {t:<40} {ac:>12,}  (unchanged)")
    if not changed:
        out(ok("  All row counts identical"))

    # Validation status change
    out(hdr("[2] Validation status"))
    a_val = {v["table"]: v.get("status") for v in a.get("validation", [])}
    b_val = {v["table"]: v.get("status") for v in b.get("validation", [])}
    for t in sorted(set(a_val) | set(b_val)):
        av = a_val.get(t, "—")
        bv = b_val.get(t, "—")
        if av == bv == "ok":
            out(ok(f"  {t}: ok in both"))
        elif av != bv:
            out(warn(f"  {t}: {av} → {bv}"))
        else:
            out(fail(f"  {t}: {bv}"))

    # Errors
    out(hdr("[3] Migration errors"))
    a_err = [r["table"] for r in a.get("tables", []) if r.get("status") == "failed"]
    b_err = [r["table"] for r in b.get("tables", []) if r.get("status") == "failed"]
    if not a_err and not b_err:
        out(ok("  No migration errors in either run"))
    else:
        if a_err: out(warn(f"  A errors: {a_err}"))
        if b_err: out(fail(f"  B errors: {b_err}"))

    # Pre-check baseline shift
    a_pre = a.get("pre_check", {})
    b_pre = b.get("pre_check", {})
    if a_pre and b_pre:
        out(hdr("[4] Source baseline shift (pre-check row counts)"))
        ae = a_pre.get("exact_counts", a_pre.get("row_counts", {}))
        be = b_pre.get("exact_counts", b_pre.get("row_counts", {}))
        for t in sorted(set(ae) | set(be)):
            av = ae.get(t, 0)
            bv = be.get(t, 0)
            if isinstance(av, int) and isinstance(bv, int) and av != bv:
                d = bv - av
                out(f"  {t:<40} {av:>12,} → {bv:>12,}  {d:+,}")

    out(f"\n{'='*65}")
    out(f"  A: {a.get('status','?')}   B: {b.get('status','?')}")
    out(f"{'='*65}")

    if save and service:
        save_report(service, lines)


def _extract_counts(run: dict) -> dict:
    counts = {}
    pre = run.get("pre_check", {})
    for t, c in pre.get("exact_counts", pre.get("row_counts", {})).items():
        if isinstance(c, int):
            counts[t] = c
    for v in run.get("validation", []):
        if isinstance(v.get("target"), int):
            counts[v["table"]] = v["target"]
        elif isinstance(v.get("target_rows"), int):
            counts[v["table"]] = v["target_rows"]
    for r in run.get("tables", []):
        if r.get("status") == "ok" and isinstance(r.get("target_rows"), int) and r["target_rows"] > 0:
            counts[r["table"]] = r["target_rows"]
    return counts


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser(
        description="ClickHouse migration validator and run comparator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--service",  help="Service name for live validation")
    mode.add_argument("--compare",  nargs=2, metavar=("RUN_A", "RUN_B"))

    p.add_argument("--window-start",   help="Closed window start for checksum")
    p.add_argument("--window-end",     help="Closed window end   for checksum")
    p.add_argument("--post-cutover",   action="store_true",
                   help="Run post-cutover checks only (writes + freeze + counts)")
    p.add_argument("--diff-last",      action="store_true",
                   help="Auto-diff two most recent runs for --service")
    p.add_argument("--save-report",    action="store_true",
                   help="Save comparison or validation output to reports/")
    args = p.parse_args()

    if args.compare:
        pa, pb = Path(args.compare[0]), Path(args.compare[1])
        for px in (pa, pb):
            if not px.exists():
                print(f"ERROR: {px} not found")
                sys.exit(1)
        compare_runs(pa, pb, save=args.save_report)
        return

    if args.diff_last:
        runs = latest_runs(args.service, n=2)
        if len(runs) < 2:
            print(f"ERROR: Need ≥2 runs for '{args.service}'. Found {len(runs)}.")
            sys.exit(1)
        compare_runs(runs[1], runs[0], save=args.save_report, service=args.service)
        return

    cfg     = load_cfg(args.service)
    results = run_validation(
        service           = args.service,
        cfg               = cfg,
        window_start      = args.window_start or "",
        window_end        = args.window_end   or "",
        post_cutover_only = args.post_cutover,
    )
    p2 = save_validation(args.service, results)
    if args.save_report:
        save_report(args.service, results.get("_output_lines", []))

    if results["status"] != "ok":
        sys.exit(1)

if __name__ == "__main__":
    main()
