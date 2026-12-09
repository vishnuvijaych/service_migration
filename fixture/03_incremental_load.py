#!/usr/bin/env python3
"""
03_incremental_load.py — Insert 500K new rows simulating live ingest.

Run this WHILE the migration is in progress (Phase 1 complete, Phase 2
catch-up running) to simulate the ingest pipeline still writing to the source.

WARNING: Run this EXACTLY ONCE per test cycle. Running it a second time
inserts duplicate rows into MergeTree tables (users, sessions), which will
produce validation failures. If you need to reset, truncate those tables
on the source before re-running.

All new rows use timestamps from 2024-06-01 onwards (after the initial
load window), clearly distinct from historical data, captured by Phase 2.

Row distribution (~500K new rows):
    app_db.events           300,000  (high-velocity)
    app_db.users             20,000  (new signups — user_id > 100,000)
    analytics_db.pageviews  170,000
    analytics_db.sessions    10,000
    app_db.config             0      (static)
    analytics_db.dimensions   0      (static)

Usage:
    export CH_SOURCE_HOST="<source_host>"
    export CH_SOURCE_PASSWORD="<password>"
    uv run fixture/03_incremental_load.py

    uv run fixture/03_incremental_load.py --spread-over-minutes 5
    uv run fixture/03_incremental_load.py --scale 0.1   # 50K rows
"""

import argparse
import os
import random
import time
import uuid
from datetime import datetime, timedelta

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: uv sync")
    raise

BATCH = 5_000

PLANS       = ["free", "starter", "pro", "enterprise"]
COUNTRIES   = ["US", "GB", "DE", "FR", "JP", "CA", "AU", "BR", "IN", "SG"]
EVENT_TYPES = ["page_view", "click", "form_submit", "search", "purchase", "logout"]
PAGES       = ["/home", "/pricing", "/docs", "/blog", "/login", "/signup", "/dashboard"]
URLS        = ["/", "/pricing", "/blog", "/docs/api", "/signup", "/login", "/dashboard/analytics"]
REFS        = ["google.com", "twitter.com", "direct", "linkedin.com", "hackernews.com"]

INC_BASE = datetime(2024, 6, 1, 0, 0, 0)
INC_END  = datetime(2024, 9, 1, 0, 0, 0)
INC_SPAN = int((INC_END - INC_BASE).total_seconds())

def make_client(host, password, user="default", port=8443):
    return clickhouse_connect.get_client(
        host=host, port=port, user=user, password=password,
        secure=True, connect_timeout=30, send_receive_timeout=300,
    )

def rand_ts(rng) -> str:
    t = INC_BASE + timedelta(seconds=rng.randint(0, INC_SPAN))
    return t.strftime("%Y-%m-%d %H:%M:%S.") + f"{rng.randint(0,999):03d}"

def insert_batches(client, database, table, columns, rows, sleep_per_batch=0.0):
    total = 0
    for i in range(0, len(rows), BATCH):
        batch = rows[i:i + BATCH]
        client.insert(f"{database}.{table}", batch, column_names=columns)
        total += len(batch)
        print(f"  {database}.{table}: {total:,}/{len(rows):,}", end="\r")
        if sleep_per_batch > 0:
            time.sleep(sleep_per_batch)
    print(f"  {database}.{table}: {total:,} rows  ✓  (incremental)")
    return total

def check_already_run(client) -> bool:
    """Warn if incremental rows already exist (suggests script was run before)."""
    try:
        cnt = client.query(
            "SELECT count() FROM app_db.events WHERE created_at >= '2024-06-01 00:00:00'"
        ).result_rows[0][0]
        return cnt > 0
    except Exception:
        return False

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host",                default=os.environ.get("CH_SOURCE_HOST",     ""))
    p.add_argument("--password",            default=os.environ.get("CH_SOURCE_PASSWORD", ""))
    p.add_argument("--user",                default=os.environ.get("CH_SOURCE_USER",     "default"))
    p.add_argument("--port",                type=int, default=8443)
    p.add_argument("--spread-over-minutes", type=float, default=0)
    p.add_argument("--scale",               type=float, default=1.0)
    p.add_argument("--force",               action="store_true",
                   help="Skip the already-run check and insert anyway")
    args = p.parse_args()

    if not args.host or not args.password:
        print("ERROR: --host and --password required (or CH_SOURCE_HOST / CH_SOURCE_PASSWORD)")
        raise SystemExit(1)

    client = make_client(args.host, args.password, args.user, args.port)
    print(f"\nConnected to {args.host}  (ClickHouse {client.server_version})")

    # Guard against running twice (R5-2)
    if not args.force and check_already_run(client):
        print("\n  ⚠  WARNING: incremental rows already exist in app_db.events "
              "(created_at >= 2024-06-01).")
        print("     Running again inserts DUPLICATE rows into MergeTree tables.")
        print("     If you need to reset: TRUNCATE the relevant tables on source first.")
        print("     To proceed anyway: pass --force")
        raise SystemExit(1)

    # Use time-based seed so UUIDs differ on every run (R5-2)
    rng = random.Random(int(time.time()))

    scale      = max(0.01, min(1.0, args.scale))
    n_events   = int(300_000 * scale)
    n_users    = int( 20_000 * scale)
    n_views    = int(170_000 * scale)
    n_sessions = int( 10_000 * scale)
    total_rows = n_events + n_users + n_views + n_sessions

    batches_total    = total_rows / BATCH
    sleep_per_batch  = (args.spread_over_minutes * 60 / batches_total) if args.spread_over_minutes > 0 else 0
    max_user_id      = 100_000

    print(f"\nInserting {total_rows:,} incremental rows")
    print(f"Timestamps: {INC_BASE.date()} → {INC_END.date()}")
    if sleep_per_batch > 0:
        print(f"Spread over {args.spread_over_minutes:.1f}min (~{sleep_per_batch:.2f}s/batch)")
    print()

    # app_db.events
    cols = ["event_id", "user_id", "session_id", "event_type", "page", "properties", "created_at"]
    rows = [(str(uuid.uuid4()), rng.randint(1, max_user_id), str(uuid.uuid4()),
             rng.choice(EVENT_TYPES), rng.choice(PAGES),
             f'{{"ab_test": "{rng.randint(1,4)}", "source": "incremental"}}',
             rand_ts(rng)) for _ in range(n_events)]
    insert_batches(client, "app_db", "events", cols, rows, sleep_per_batch)

    # app_db.users — start user_id above initial load max to avoid collision
    cols = ["user_id", "email", "plan", "country", "created_at", "updated_at"]
    rows = []
    for i in range(max_user_id + 1, max_user_id + n_users + 1):
        ts = rand_ts(rng)
        rows.append((i, f"newuser_{i}@example.com", rng.choice(PLANS), rng.choice(COUNTRIES), ts, ts))
    insert_batches(client, "app_db", "users", cols, rows, sleep_per_batch)

    # analytics_db.pageviews
    cols = ["view_id", "session_id", "user_id", "url", "referrer", "duration_ms", "created_at"]
    rows = [(str(uuid.uuid4()), str(uuid.uuid4()), rng.randint(1, max_user_id + n_users),
             rng.choice(URLS), rng.choice(REFS), rng.randint(500, 30000),
             rand_ts(rng)) for _ in range(n_views)]
    insert_batches(client, "analytics_db", "pageviews", cols, rows, sleep_per_batch)

    # analytics_db.sessions
    cols = ["session_id", "user_id", "started_at", "ended_at", "page_count", "country"]
    rows = []
    for _ in range(n_sessions):
        start_sec = rng.randint(0, INC_SPAN - 3600)
        start = (INC_BASE + timedelta(seconds=start_sec)).strftime("%Y-%m-%d %H:%M:%S.000")
        end   = (INC_BASE + timedelta(seconds=start_sec + rng.randint(60, 3600))).strftime("%Y-%m-%d %H:%M:%S.000")
        rows.append((str(uuid.uuid4()), rng.randint(1, max_user_id + n_users),
                     start, end, rng.randint(1, 30), rng.choice(COUNTRIES)))
    insert_batches(client, "analytics_db", "sessions", cols, rows, sleep_per_batch)

    print("\n── Verification ─────────────────────────────────────")
    for db, t, ts_col in [
        ("app_db", "events",   "created_at"),
        ("app_db", "users",    "created_at"),
        ("analytics_db", "pageviews", "created_at"),
        ("analytics_db", "sessions",  "started_at"),
    ]:
        total = client.query(f"SELECT count() FROM `{db}`.`{t}`").result_rows[0][0]
        inc   = client.query(f"SELECT count() FROM `{db}`.`{t}` WHERE {ts_col} >= '2024-06-01 00:00:00'").result_rows[0][0]
        print(f"  {db}.{t:<20} {total:>10,} total  ({inc:,} incremental)")

    print(f"\n✓  Incremental load complete ({total_rows:,} rows inserted).")
    print("\n  Phase 2 delta catch-up will pick up these rows.")
    print("  Anchor hint: --delta-from anchor is already stored in services/<name>.json")
