#!/usr/bin/env python3
"""
02_initial_load.py — Load 1M rows across both databases.

This is Phase 0 of the test fixture: populate the SOURCE service with
the initial dataset before any migration begins.

Row distribution:
    app_db.events        600,000  rows  (60% of load)
    app_db.users         100,000  rows
    app_db.config            200  rows  (static — no timestamp)
    analytics_db.pageviews 250,000 rows
    analytics_db.sessions   50,000 rows
    analytics_db.dimensions    150 rows  (static — no timestamp)
    ──────────────────────────────────
    TOTAL                ~1,000,350 rows

All timestamps fall in the window 2024-01-01 → 2024-06-01 so there
is a clear closed historical window for checksum validation.

Usage:
    export CH_SOURCE_HOST="<gcp_host>"
    export CH_SOURCE_PASSWORD="<password>"
    python 02_initial_load.py

    # Or pass explicitly:
    python 02_initial_load.py --host <gcp_host> --password <pw>
"""

import argparse
import os
import random
import uuid
from datetime import datetime, timedelta

try:
    import clickhouse_connect
except ImportError:
    print("ERROR: pip install clickhouse-connect")
    raise

BATCH = 10_000  # rows per insert batch

PLANS      = ["free", "starter", "pro", "enterprise"]
COUNTRIES  = ["US", "GB", "DE", "FR", "JP", "CA", "AU", "BR", "IN", "SG"]
EVENT_TYPES= ["page_view", "click", "form_submit", "search", "purchase", "logout"]
PAGES      = ["/home", "/pricing", "/docs", "/blog", "/login", "/signup", "/dashboard"]

BASE_TS = datetime(2024, 1, 1, 0, 0, 0)
END_TS  = datetime(2024, 6, 1, 0, 0, 0)
SPAN_SEC = int((END_TS - BASE_TS).total_seconds())

def rand_ts(offset_sec: int = 0) -> str:
    t = BASE_TS + timedelta(seconds=random.randint(0, SPAN_SEC - offset_sec))
    return t.strftime("%Y-%m-%d %H:%M:%S.") + f"{random.randint(0,999):03d}"

def make_client(host: str, password: str, user: str = "default", port: int = 8443):
    return clickhouse_connect.get_client(
        host=host, port=port, user=user, password=password,
        secure=True, connect_timeout=30, send_receive_timeout=300,
    )

def insert_batches(client, database: str, table: str, columns: list[str],
                   rows: list, batch_size: int = BATCH) -> int:
    total = 0
    for i in range(0, len(rows), batch_size):
        batch = rows[i:i + batch_size]
        client.insert(f"{database}.{table}", batch, column_names=columns)
        total += len(batch)
        print(f"  {database}.{table}: {total:,}/{len(rows):,}", end="\r")
    print(f"  {database}.{table}: {total:,} rows  ✓")
    return total

# ── Generators ────────────────────────────────────────────────────────────────

def gen_users(n: int) -> tuple:
    cols = ["user_id", "email", "plan", "country", "created_at", "updated_at"]
    rows = []
    for i in range(1, n + 1):
        ts = rand_ts()
        rows.append((
            i,
            f"user_{i}@example.com",
            random.choice(PLANS),
            random.choice(COUNTRIES),
            ts, ts,
        ))
    return cols, rows

def gen_events(n: int, max_user_id: int) -> tuple:
    cols = ["event_id", "user_id", "session_id", "event_type", "page", "properties", "created_at"]
    rows = []
    for _ in range(n):
        rows.append((
            str(uuid.uuid4()),
            random.randint(1, max_user_id),
            str(uuid.uuid4()),
            random.choice(EVENT_TYPES),
            random.choice(PAGES),
            f'{{"ab_test": "{random.randint(1,4)}", "referrer": "google"}}',
            rand_ts(),
        ))
    return cols, rows

def gen_config() -> tuple:
    cols  = ["key", "value", "category", "enabled"]
    items = [
        ("feature_dark_mode",        "true",    "features",  1),
        ("feature_new_dashboard",    "false",   "features",  0),
        ("feature_ai_search",        "true",    "features",  1),
        ("rate_limit_free",          "100",     "limits",    1),
        ("rate_limit_starter",       "1000",    "limits",    1),
        ("rate_limit_pro",           "10000",   "limits",    1),
        ("max_upload_mb",            "50",      "limits",    1),
        ("support_email",            "help@co", "contact",   1),
        ("maintenance_window",       "sunday",  "ops",       1),
        ("retention_days_free",      "30",      "retention", 1),
        ("retention_days_starter",   "90",      "retention", 1),
        ("retention_days_pro",       "365",     "retention", 1),
    ]
    # Pad to 200 rows
    for i in range(len(items), 200):
        items.append((f"config_key_{i}", f"value_{i}", "misc", 1))
    return cols, items

def gen_pageviews(n: int, max_user_id: int) -> tuple:
    cols = ["view_id", "session_id", "user_id", "url", "referrer", "duration_ms", "created_at"]
    urls = ["/", "/pricing", "/blog", "/docs/api", "/signup", "/login", "/dashboard/analytics"]
    refs = ["google.com", "twitter.com", "direct", "linkedin.com", "hackernews.com"]
    rows = []
    for _ in range(n):
        rows.append((
            str(uuid.uuid4()),
            str(uuid.uuid4()),
            random.randint(1, max_user_id),
            random.choice(urls),
            random.choice(refs),
            random.randint(500, 30000),
            rand_ts(),
        ))
    return cols, rows

def gen_sessions(n: int, max_user_id: int) -> tuple:
    cols = ["session_id", "user_id", "started_at", "ended_at", "page_count", "country"]
    rows = []
    for _ in range(n):
        start_sec = random.randint(0, SPAN_SEC - 3600)
        start = (BASE_TS + timedelta(seconds=start_sec)).strftime("%Y-%m-%d %H:%M:%S.000")
        end   = (BASE_TS + timedelta(seconds=start_sec + random.randint(60, 3600))).strftime("%Y-%m-%d %H:%M:%S.000")
        rows.append((
            str(uuid.uuid4()),
            random.randint(1, max_user_id),
            start, end,
            random.randint(1, 30),
            random.choice(COUNTRIES),
        ))
    return cols, rows

def gen_dimensions() -> tuple:
    cols  = ["dim_key", "dim_value", "dim_group", "sort_order"]
    items = []
    for i, c in enumerate(COUNTRIES):
        items.append((c, f"country_{c}", "country", i))
    for i, p in enumerate(PLANS):
        items.append((p, f"Plan: {p.title()}", "plan", i))
    for i, e in enumerate(EVENT_TYPES):
        items.append((e, e.replace("_", " ").title(), "event_type", i))
    for i, pg in enumerate(PAGES):
        items.append((pg, f"Page: {pg}", "page", i))
    # Pad to 150
    for i in range(len(items), 150):
        items.append((f"dim_{i}", f"Dimension {i}", "misc", i))
    return cols, items


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    p = argparse.ArgumentParser(description="Load initial fixture data into source service")
    p.add_argument("--host",     default=os.environ.get("CH_SOURCE_HOST",     ""))
    p.add_argument("--password", default=os.environ.get("CH_SOURCE_PASSWORD", ""))
    p.add_argument("--user",     default=os.environ.get("CH_SOURCE_USER",     "default"))
    p.add_argument("--port",     type=int, default=8443)
    args = p.parse_args()

    if not args.host or not args.password:
        print("ERROR: --host and --password required (or set CH_SOURCE_HOST / CH_SOURCE_PASSWORD)")
        raise SystemExit(1)

    client = make_client(args.host, args.password, args.user, args.port)
    print(f"\nConnected to {args.host}  (ClickHouse {client.server_version})")

    random.seed(42)   # reproducible fixture

    print("\n── app_db ───────────────────────────────────────────")
    n_users = 100_000
    cols, rows = gen_users(n_users)
    insert_batches(client, "app_db", "users", cols, rows)

    cols, rows = gen_events(600_000, n_users)
    insert_batches(client, "app_db", "events", cols, rows)

    cols, rows = gen_config()
    insert_batches(client, "app_db", "config", cols, rows)

    print("\n── analytics_db ─────────────────────────────────────")
    cols, rows = gen_pageviews(250_000, n_users)
    insert_batches(client, "analytics_db", "pageviews", cols, rows)

    cols, rows = gen_sessions(50_000, n_users)
    insert_batches(client, "analytics_db", "sessions", cols, rows)

    cols, rows = gen_dimensions()
    insert_batches(client, "analytics_db", "dimensions", cols, rows)

    print("\n── Verification ─────────────────────────────────────")
    for db, t in [
        ("app_db", "events"), ("app_db", "users"), ("app_db", "config"),
        ("analytics_db", "pageviews"), ("analytics_db", "sessions"), ("analytics_db", "dimensions"),
    ]:
        cnt = client.query(f"SELECT count() FROM `{db}`.`{t}`").result_rows[0][0]
        print(f"  {db}.{t:<20} {cnt:>10,} rows")

    print("\n✓  Initial load complete.")
    print("\n  Anchor timestamp window for checksum validation:")
    print(f"    --window-start '2024-01-01 00:00:00'")
    print(f"    --window-end   '2024-06-01 00:00:00'")
    print("\n  Next: record now() as your Phase 1 migration anchor,")
    print("  then run: python ch_migrate.py --service <name>")

if __name__ == "__main__":
    main()
