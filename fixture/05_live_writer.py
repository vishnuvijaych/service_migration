#!/usr/bin/env python3
"""
05_live_writer.py — Continuous live ingest with current timestamps.

Simulates the application's write path through a migration:

    --mode source   pre-migration / Phase 1: writes go to the source only
    --mode dual     Phase 2: every batch is written to source AND target
    --mode target   post-cutover: writes go to the target only

Writes one batch per second to app_db.events, app_db.users,
analytics_db.pageviews and analytics_db.sessions. Static tables are untouched.
Stops on Ctrl-C / SIGTERM or after --duration-sec and prints per-side totals.

Usage:
    export CH_SOURCE_HOST=... CH_SOURCE_PASSWORD=...
    export CH_TARGET_HOST=... CH_TARGET_PASSWORD=...
    uv run fixture/05_live_writer.py --mode source
    uv run fixture/05_live_writer.py --mode dual   --rows-per-sec 50
    uv run fixture/05_live_writer.py --mode target --duration-sec 600
    uv run fixture/05_live_writer.py --mode dual --databases app_db
"""

import argparse
import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: clickhouse-connect missing — run: uv sync")
    sys.exit(1)

PLANS       = ["free", "starter", "pro", "enterprise"]
COUNTRIES   = ["US", "GB", "DE", "FR", "JP", "CA", "AU", "BR", "IN", "SG"]
EVENT_TYPES = ["page_view", "click", "form_submit", "search", "purchase", "logout"]
PAGES       = ["/home", "/pricing", "/docs", "/blog", "/login", "/signup", "/dashboard"]
URLS        = ["/", "/pricing", "/blog", "/docs/api", "/signup", "/login", "/dashboard/analytics"]
REFS        = ["google.com", "twitter.com", "direct", "linkedin.com", "hackernews.com"]

TABLES = {
    ("app_db", "events"):          ["event_id", "user_id", "session_id", "event_type", "page", "properties", "created_at"],
    ("app_db", "users"):           ["user_id", "email", "plan", "country", "created_at", "updated_at"],
    ("analytics_db", "pageviews"): ["view_id", "session_id", "user_id", "url", "referrer", "duration_ms", "created_at"],
    ("analytics_db", "sessions"):  ["session_id", "user_id", "started_at", "ended_at", "page_count", "country"],
}

def client_for(side: str):
    host = os.environ.get(f"CH_{side.upper()}_HOST")
    pw   = os.environ.get(f"CH_{side.upper()}_PASSWORD")
    if not host or not pw:
        print(f"ERROR: CH_{side.upper()}_HOST and CH_{side.upper()}_PASSWORD are required")
        sys.exit(1)
    return clickhouse_connect.get_client(
        host=host, port=8443, user=os.environ.get(f"CH_{side.upper()}_USER", "default"),
        password=pw, secure=True, connect_timeout=30, send_receive_timeout=120,
    )

def make_batch(rng, n: int, next_user_id: int) -> dict:
    # tz-aware: clickhouse-connect treats naive datetimes as local time
    now = datetime.now(timezone.utc)
    n_events, n_views = max(1, n * 6 // 10), max(1, n * 3 // 10)
    n_users, n_sessions = max(1, n // 20), max(1, n // 20)
    tag = '{"source": "live_writer"}'
    return {
        ("app_db", "events"): [
            (uuid.uuid4(), rng.randint(1, 120_000), uuid.uuid4(), rng.choice(EVENT_TYPES),
             rng.choice(PAGES), tag, now) for _ in range(n_events)],
        ("app_db", "users"): [
            (next_user_id + i, f"live_{next_user_id + i}@example.com", rng.choice(PLANS),
             rng.choice(COUNTRIES), now, now) for i in range(n_users)],
        ("analytics_db", "pageviews"): [
            (uuid.uuid4(), uuid.uuid4(), rng.randint(1, 120_000), rng.choice(URLS),
             rng.choice(REFS), rng.randint(500, 30_000), now) for _ in range(n_views)],
        ("analytics_db", "sessions"): [
            (uuid.uuid4(), rng.randint(1, 120_000), now, None, rng.randint(1, 30),
             rng.choice(COUNTRIES)) for _ in range(n_sessions)],
    }

def main():
    p = argparse.ArgumentParser(description="Live ingest simulator (source / dual / target writes)")
    p.add_argument("--mode", choices=("source", "dual", "target"), required=True)
    p.add_argument("--rows-per-sec", type=int, default=40)
    p.add_argument("--duration-sec", type=int, default=0, help="0 = run until stopped")
    p.add_argument("--databases", default="app_db,analytics_db",
                   help="Comma-separated fixture databases to write to")
    p.add_argument("--ledger", help="Append per-side row totals as JSON to this file on exit")
    args = p.parse_args()

    sides   = {"source": ["source"], "dual": ["source", "target"], "target": ["target"]}[args.mode]
    clients = {s: client_for(s) for s in sides}
    dbs     = set(args.databases.split(","))
    totals  = {s: {f"{d}.{t}": 0 for d, t in TABLES if d in dbs} for s in sides}
    errors  = {s: 0 for s in sides}
    rng     = random.Random()
    # Unique per run so MergeTree users rows never collide across runs.
    next_user_id = 1_000_000 + (int(time.time()) % 100_000) * 1_000

    stop = False
    def _stop(*_):
        nonlocal stop
        stop = True
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    started = time.time()
    print(f"[live_writer] mode={args.mode} sides={sides} rate≈{args.rows_per_sec}/s", flush=True)
    while not stop and (args.duration_sec == 0 or time.time() - started < args.duration_sec):
        tick = time.time()
        batch = make_batch(rng, args.rows_per_sec, next_user_id)
        next_user_id += len(batch[("app_db", "users")])
        for side in sides:   # source first, like an app writing old → new
            for (db, t), rows in batch.items():
                if db not in dbs:
                    continue
                try:
                    clients[side].insert(f"{db}.{t}", rows, column_names=TABLES[(db, t)])
                    totals[side][f"{db}.{t}"] += len(rows)
                except Exception as e:
                    errors[side] += 1
                    print(f"[live_writer] {side} {db}.{t} insert failed: {str(e)[:160]}", flush=True)
        if int(tick - started) % 30 == 0:
            summary = {s: sum(v.values()) for s, v in totals.items()}
            print(f"[live_writer] {int(tick - started)}s  rows={summary}  errors={errors}", flush=True)
        time.sleep(max(0.0, 1.0 - (time.time() - tick)))

    result = {"mode": args.mode, "started": datetime.fromtimestamp(started, timezone.utc).isoformat(),
              "stopped": datetime.now(timezone.utc).isoformat(), "totals": totals, "errors": errors}
    print("[live_writer] done " + json.dumps(result), flush=True)
    if args.ledger:
        with open(args.ledger, "a") as f:
            f.write(json.dumps(result) + "\n")

if __name__ == "__main__":
    main()
