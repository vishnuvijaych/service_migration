#!/usr/bin/env python3
"""
04_verify_fixture.py — Sanity check counts on source and/or target.

Run at any point during the migration to compare row counts between
source and target across all fixture tables.

Usage:
    uv run fixture/04_verify_fixture.py \
        --src-host <source_host> --src-password <pw> \
        --tgt-host <target_host> --tgt-password <pw>

    # Source only (before migration starts):
    uv run fixture/04_verify_fixture.py \
        --src-host <source_host> --src-password <pw>
"""

import argparse
import os

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: uv sync")
    raise

TABLES = [
    ("app_db",       "events",     "created_at"),
    ("app_db",       "users",      "created_at"),
    ("app_db",       "config",     None),           # static
    ("analytics_db", "pageviews",  "created_at"),
    ("analytics_db", "sessions",   "started_at"),
    ("analytics_db", "dimensions", None),           # static
]

def make_client(host, password, user="default", port=8443):
    return clickhouse_connect.get_client(
        host=host, port=port, user=user, password=password,
        secure=True, connect_timeout=15, send_receive_timeout=60,
    )

def get_counts(client, db, table, ts_col):
    total = client.query(f"SELECT count() FROM `{db}`.`{table}`").result_rows[0][0]
    hist  = client.query(f"""
        SELECT count() FROM `{db}`.`{table}`
        WHERE {ts_col} < '2024-06-01 00:00:00'
    """).result_rows[0][0] if ts_col else total
    inc   = total - hist if ts_col else 0
    return total, hist, inc

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--src-host",     default=os.environ.get("CH_SOURCE_HOST",     ""))
    p.add_argument("--src-password", default=os.environ.get("CH_SOURCE_PASSWORD", ""))
    p.add_argument("--src-user",     default=os.environ.get("CH_SOURCE_USER",     "default"))
    p.add_argument("--tgt-host",     default=os.environ.get("CH_TARGET_HOST",     ""))
    p.add_argument("--tgt-password", default=os.environ.get("CH_TARGET_PASSWORD", ""))
    p.add_argument("--tgt-user",     default=os.environ.get("CH_TARGET_USER",     "default"))
    p.add_argument("--port",         type=int, default=8443)
    args = p.parse_args()

    src = make_client(args.src_host, args.src_password, args.src_user, args.port) if args.src_host else None
    tgt = make_client(args.tgt_host, args.tgt_password, args.tgt_user, args.port) if args.tgt_host else None

    if not src and not tgt:
        print("ERROR: at least --src-host is required")
        raise SystemExit(1)

    GRN = "\033[32m"; RED = "\033[31m"; YLW = "\033[33m"; RST = "\033[0m"

    header = f"\n  {'Table':<35} {'SRC total':>12} {'SRC hist':>12} {'SRC incr':>10}"
    if tgt:
        header += f"  {'TGT total':>12} {'Δ':>10}  Status"
    print(header)
    print("  " + "─" * (90 if tgt else 55))

    for db, table, ts_col in TABLES:
        tag = f"{db}.{table}"
        static = ts_col is None

        if src:
            try:
                s_total, s_hist, s_inc = get_counts(src, db, table, ts_col)
            except Exception as e:
                print(f"  {tag:<35}  ERROR: {e}")
                continue
        else:
            s_total = s_hist = s_inc = 0

        row = f"  {tag:<35} {s_total:>12,} {s_hist:>12,} {s_inc:>10,}"

        if tgt:
            try:
                t_total, _, _ = get_counts(tgt, db, table, ts_col)
                delta = t_total - s_total
                if delta == 0:
                    status = f"{GRN}✓ match{RST}"
                elif abs(delta) / max(s_total, 1) < 0.0001:
                    status = f"{YLW}~ {delta:+,} (<0.01%){RST}"
                else:
                    pct = delta / max(s_total, 1) * 100
                    status = f"{RED}✗ {delta:+,} ({pct:.1f}%){RST}"
                row += f"  {t_total:>12,} {delta:>10,}  {status}"
            except Exception as e:
                row += f"  {'ERROR':>12}"
        elif static:
            row += f"  (static — no ts)"

        print(row)

    print()
    if tgt:
        print("  Legend: ✓ counts match  ~ within 0.01% (normal during dual-write)  ✗ mismatch")
    print()

if __name__ == "__main__":
    main()
