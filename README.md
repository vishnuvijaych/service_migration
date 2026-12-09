# ClickHouse Cloud — GCP to AWS Migration Toolkit

End-to-end toolkit for migrating ClickHouse Cloud services from GCP to AWS.
Config-driven, one service at a time, every run stored automatically.

---

## Repository layout

```
├── ch_setup.py                     Config wizard — run once per service
├── ch_migrate.py                   Migration runner — Phase 1, Phase 2, cutover verify
├── ch_validate.py                  Live validation + run comparison
├── ch_status.py                    Status overview of all services
│
├── services/
│   ├── service_config_template.json  Copy this to create a new service config
│   └── *.json                        Your actual configs — gitignored (contain passwords)
│
├── runs/                           Run result JSON files — gitignored
├── logs/                           Run log files — gitignored
├── reports/                        Comparison reports — gitignored
│
├── fixture/
│   ├── 01_create_schema.sql        Create test databases + tables on source
│   ├── 02_initial_load.py          Load 1M initial rows
│   ├── 03_incremental_load.py      Insert 500K rows simulating live ingest
│   ├── 04_verify_fixture.py        Verify row counts on source and/or target
│   ├── app_db_test_config.json     Pre-filled config template for app_db fixture
│   └── analytics_db_test_config.json  Pre-filled config template for analytics_db
│
├── docs/
│   ├── CH_GCP_to_AWS_Migration_Playbook.docx   Full operator guide
│   └── CH_Migration_Toolkit_Changelog.docx     Version history and known issues
│
├── requirements.txt
├── RUNBOOK.md                      Quick start — read this first if you just cloned
└── .gitignore
```

---

## Prerequisites

```bash
pip install -r requirements.txt
# Requires: clickhouse-connect >= 0.7.0, Python >= 3.10
```

---

## Credentials

Passwords are never stored in git. Set them as environment variables:

```bash
export CH_GCP_PASSWORD="your_source_password"
export CH_AWS_PASSWORD="your_target_password"
```

The tools read these automatically. You can also pass `--gcp-password` and `--aws-password`
as CLI flags, but environment variables are preferred — CLI flags appear in shell history.

---

## Migration workflow

### Phase 0 — Setup

Run once per service before migrating:

```bash
python ch_setup.py --service <name>
```

Prompts for source/target hostnames, credentials, and database. Tests both connections.
Scans all tables and auto-detects which have no timestamp column (marks them as **static** —
full copy in Phase 1, skipped in Phase 2). Saves `services/<name>.json`.

```bash
python ch_setup.py --list           # all configured services
python ch_setup.py --show <name>    # review config (passwords masked)
```

To load from a pre-filled JSON instead of prompting:
```bash
python ch_setup.py --service <name> --from-json my_config.json
```

---

### Check status at any time

```bash
python ch_status.py                 # one-line summary per service
python ch_status.py <name>          # detail: phase, anchors, recent runs, next step
python ch_status.py <name> --logs   # include log file paths
```

---

### Phase 1 — Historical migration

```bash
# Always dry-run first (prints SQL, writes nothing)
python ch_migrate.py --service <name> --dry-run

# Pre-migration baseline (row counts, mutations check, no data movement)
python ch_migrate.py --service <name> --pre-check

# Run Phase 1
python ch_migrate.py --service <name>
```

Phase 1 runs: pre-checks → anchor recording → DDL replication → parallel data transfer
→ MV recreation → row count validation. Anchors are saved to `services/<name>.json`
immediately after recording, before any data moves.

**If Phase 1 fails partway through:** re-run as-is. Tables where target already matches
source are skipped (resume). Failed tables were auto-truncated on failure, so re-run
starts clean without `--truncate-target`.

**For a complete fresh restart:**
```bash
python ch_migrate.py --service <name> --truncate-target
```

---

### Validate after Phase 1

```bash
python ch_validate.py --service <name>

# With closed-window checksum (strongest integrity check)
python ch_validate.py --service <name> \
  --window-start "YYYY-MM-DD HH:MM:SS" \
  --window-end   "YYYY-MM-DD HH:MM:SS"

# Save a report file
python ch_validate.py --service <name> --save-report
```

Checks: schema drift, engine match, row counts, checksums, Phase 2 gap coverage,
static table parity, MV double-count detection, query logging.

---

### Phase 2 — Delta catch-up

**Enable dual-write in your application first** (write to both GCP and AWS).

```bash
python ch_migrate.py --service <name> --phase2

# For tmux / nohup / non-interactive sessions, give the dual-write start explicitly:
python ch_migrate.py --service <name> --phase2 --confirm-dual-write \
  --dual-write-start "YYYY-MM-DD HH:MM:SS"
```

Phase 2 closes the gap between the Phase 1 copy and the moment dual-write started.
It copies bounded windows over `[anchor − buffer, dual-write start)` and is complete when
every table has reached the dual-write start. Rows after that already reached the target
through dual-write, so they are not copied again: re-copying them would fire the target's
materialized views a second time and leave duplicates in ReplacingMergeTree tables.

**Dual-write start** is the UTC time from which *all* writers were writing to both services.
Pass it with `--dual-write-start`, or enter it at the prompt. If you don't, Phase 2 uses
the current time. A time that's too late is safe (some dual-written rows get re-copied). A
time that's too early loses rows. The value is saved to the config, so re-runs reuse it.
A new Phase 1 clears it.

Saves progress after every pass, so it's safe to interrupt and resume. Static tables are
skipped automatically. A table that fails 5 windows in a row stops Phase 2 with an error.

**Materialized views:** rows in the anchor buffer are copied by Phase 1 and again by
Phase 2, so MVs fed by those tables count them twice. Phase 2 lists the affected MVs. For
MV-heavy services, set `anchor_safety_buffer_hours` to 0 or rebuild those MV targets for
the buffer period afterwards.

---

### Pre-cutover validation

```bash
python ch_validate.py --service <name> \
  --window-start "YYYY-MM-DD HH:MM:SS" \
  --window-end   "<phase1_anchor_timestamp>" \
  --save-report
```

All checks must pass before switching connection strings.

---

### Cutover

Switch your application write connection strings from GCP to AWS, then:

```bash
python ch_migrate.py --service <name> --verify-cutover
```

Checks: writes landing on target (last 5 min), source frozen, row count parity.
Updates phase to `cutover_complete` if all checks pass. Saves a run record.

**Quick post-cutover check only** (faster than full suite):
```bash
python ch_validate.py --service <name> --post-cutover
```

---

### Compare runs

```bash
# Auto-diff two most recent runs
python ch_validate.py --service <name> --diff-last

# Diff specific run files
python ch_validate.py --compare runs/<name>_A.json runs/<name>_B.json

# Save comparison report
python ch_validate.py --service <name> --diff-last --save-report
```

List all past runs for a service:
```bash
python ch_migrate.py --service <name> --list-runs
```

---

## Service config reference

```json
{
  "service": "my-service",
  "phase": "setup",
  "source": {
    "host": "<gcp_hostname>",
    "port": 8443,
    "user": "default",
    "password": "",
    "database": "default"
  },
  "target": {
    "host": "<aws_hostname>",
    "port": 8443,
    "user": "default",
    "password": "",
    "database": "default"
  },
  "migration": {
    "table_workers": 5,
    "delta_window_hours": 1,
    "anchor_safety_buffer_hours": 1
  },
  "tables": {
    "events": { "static": false, "delta_column": "created_at" },
    "config": { "static": true,  "delta_column": null }
  },
  "anchors": {},
  "notes": ""
}
```

| Field | Notes |
|---|---|
| `phase` | Updated automatically. Do not edit manually. |
| `anchors` | Populated by Phase 1. Do not edit manually. |
| `dual_write_start` | Set by Phase 2 (`--dual-write-start`, prompt, or now). Cleared by a new Phase 1. |
| `tables` | Auto-populated by `ch_setup.py`. Override `delta_column` per table if needed. |
| `migration.anchor_safety_buffer_hours` | Phase 2 starts catch-up this many hours before the anchor — covers late-arriving data. |
| `migration.lag_threshold_sec` | No longer used: Phase 2 finishes when it reaches the dual-write start. Safe to leave in old configs. |

---

## Test fixture

`fixture/` contains a self-contained end-to-end test using two databases and six tables
that exercise every code path: high-velocity tables, low-velocity tables, static tables
(no timestamp), and per-table delta column configuration.

| Table | Engine | Timestamp | Tests |
|---|---|---|---|
| `app_db.events` | ReplacingMergeTree | `created_at` | High-velocity delta catch-up |
| `app_db.users` | MergeTree | `created_at` | Low-velocity delta catch-up |
| `app_db.config` | MergeTree | **none** | Static table — full copy, skip in delta |
| `analytics_db.pageviews` | ReplacingMergeTree | `created_at` | Second database |
| `analytics_db.sessions` | MergeTree | `started_at` | Non-standard timestamp column name |
| `analytics_db.dimensions` | MergeTree | **none** | Second static table |

### Fixture walkthrough

**Step 1 — Create schema on source (GCP)**
```bash
clickhouse-client --host <gcp_host> --port 9440 --secure \
  --user default --password <pw> \
  --multiquery < fixture/01_create_schema.sql
```

**Step 2 — Load 1M initial rows** (timestamps Jan–Jun 2024)
```bash
export CH_SOURCE_HOST="<gcp_host>"
export CH_SOURCE_PASSWORD="<gcp_password>"
python fixture/02_initial_load.py
```

Expected counts after this step:
- `app_db.events`: 600,000 rows
- `app_db.users`: 100,000 rows
- `app_db.config`: 200 rows
- `analytics_db.pageviews`: 250,000 rows
- `analytics_db.sessions`: 50,000 rows
- `analytics_db.dimensions`: 150 rows

**Step 3 — Configure the service**
```bash
# Fill in fixture/app_db_test_config.json with real hostnames, then:
python ch_setup.py --service app-db-test \
  --from-json fixture/app_db_test_config.json

# Repeat for analytics_db:
python ch_setup.py --service analytics-db-test \
  --from-json fixture/analytics_db_test_config.json
```

**Step 4 — Run Phase 1**
```bash
python ch_migrate.py --service app-db-test --dry-run
python ch_migrate.py --service app-db-test
```

**Step 5 — Validate Phase 1**
```bash
python ch_validate.py --service app-db-test \
  --window-start "2024-01-01 00:00:00" \
  --window-end   "2024-06-01 00:00:00"
```

**Step 6 — Insert 500K incremental rows** (timestamps Jun–Sep 2024)

> ⚠️  Run this exactly once. Running it a second time inserts duplicate rows.

```bash
python fixture/03_incremental_load.py
```

This simulates live ingest still pointing at GCP after Phase 1 completes.

**Step 7 — Run Phase 2 (delta catch-up)**
```bash
python ch_migrate.py --service app-db-test --phase2
```

**Step 8 — Verify end-to-end parity**
```bash
python fixture/04_verify_fixture.py \
  --src-host <gcp_host> --src-password <pw> \
  --tgt-host <aws_host> --tgt-password <pw>

python ch_validate.py --service app-db-test
python ch_validate.py --service app-db-test --diff-last
```

---

## Documentation

| Document | Location | Purpose |
|---|---|---|
| Migration Playbook | `docs/CH_GCP_to_AWS_Migration_Playbook.docx` | End-to-end operator guide, phase-by-phase with all commands |
| Changelog | `docs/CH_Migration_Toolkit_Changelog.docx` | Version history, all changes, open issues |
| Quick start | `RUNBOOK.md` | First steps if you just cloned this repo |

---

## Security notes

- `services/*.json` files are excluded from git — they contain plaintext passwords.
- Config files are written with mode 600 (owner read/write only).
- Config writes are atomic (temp file + rename) — no partial writes on crash.
- Passwords are redacted from all log output and dry-run SQL.
- remoteSecure() credentials are masked as `[HIDDEN]` in ClickHouse query_log on v25.12+.

---

## Known issues

See `docs/CH_Migration_Toolkit_Changelog.docx` for the full list. Current open items:

- Phase 2 `--resume` from a specific interrupted window position not yet implemented (R3-6)
- Checksum `ORDER BY` uses timestamp column only — non-deterministic on timestamp ties (R4-5)
- `datetime.utcnow()` is timezone-naive — document UTC requirement for ts columns (R4-6)
- Phase 1 validation flags live-table count deltas as hard failures; should be warnings (R1-5)
