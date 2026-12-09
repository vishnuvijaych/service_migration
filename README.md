# ClickHouse Cloud — Service-to-Service Migration Toolkit

End-to-end toolkit for migrating a database between two ClickHouse Cloud services,
in any direction (GCP ↔ AWS ↔ Azure, any region). Config-driven, one service at a time,
every run stored automatically.

Phase 1 (historical copy) has two methods:

| Method | How data moves | Use when |
|---|---|---|
| `remote_secure` (default) | Target pulls each table from source with `remoteSecure()` | Moderate data volume, source reachable from target |
| `backup_restore` | `BACKUP DATABASE` on source to object storage (S3 / GCS / Azure), then `RESTORE DATABASE` on target | Large volumes, or when service-to-service network throughput is the bottleneck |

Phase 2 (delta catch-up during dual-write) always uses `remoteSecure()` — its windows are small.
See ClickHouse docs: [migrating between Cloud services](https://clickhouse.com/docs/get-started/migrate/oss-to-cloud/clickhouse-to-cloud#migrating-between-clickhouse-cloud-services)
and [backup/restore migration](https://clickhouse.com/docs/get-started/migrate/oss-to-cloud/oss-to-cloud-backup-restore).

---

## Repository layout

```
├── ch_setup.py                     Config wizard — run once per service
├── ch_migrate.py                   Migration runner — Phase 1, Phase 2, cutover verify
├── ch_validate.py                  Live validation + run comparison
├── ch_status.py                    Status overview of all services
├── ch_common.py                    Shared helpers (credential resolution)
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
│   ├── 05_live_writer.py           Live ingest: source-only / dual-write / target-only
│   ├── app_db_test_config.json     Pre-filled config template for app_db fixture
│   └── analytics_db_test_config.json  Pre-filled config template for analytics_db
│
├── docs/
│   ├── CH_GCP_to_AWS_Migration_Playbook.docx   Operator guide (written for GCP→AWS; steps apply to any direction)
│   └── CH_Migration_Toolkit_Changelog.docx     Version history and known issues
│
├── pyproject.toml / uv.lock        Dependencies (managed with uv)
├── .env.example                    Credentials template — copy to .env (gitignored)
├── RUNBOOK.md                      Quick start — read this first if you just cloned
└── .gitignore
```

---

## Prerequisites

```bash
uv sync
# Requires: Python >= 3.10; installs clickhouse-connect into .venv
```

All commands below run with `uv run`. To load credentials from `.env`:
`uv run --env-file .env ch_migrate.py ...`

---

## Credentials

Secrets are never stored in git. Leave passwords blank in the service config and set them
as environment variables (or in `.env`, see `.env.example`):

| Variable | Used for |
|---|---|
| `CH_SOURCE_PASSWORD` / `CH_TARGET_PASSWORD` | Service passwords. Override `password` in the config when set. The old `CH_GCP_PASSWORD` / `CH_AWS_PASSWORD` still work, with a deprecation warning. |
| `CH_BACKUP_ACCESS_KEY_ID` / `CH_BACKUP_SECRET_ACCESS_KEY` | `backup_restore` with S3 access keys or GCS HMAC keys |
| `CH_BACKUP_AZURE_CONNECTION_STRING` | `backup_restore` with Azure Blob Storage |

---

## Migration workflow

### Phase 0 — Setup

Run once per service before migrating:

```bash
uv run ch_setup.py --service <name>
```

Prompts for source/target hostnames, credentials, database, and the Phase 1 method
(plus backup storage settings for `backup_restore`). Tests both connections.
Scans all tables and auto-detects which have no timestamp column (marks them as **static** —
full copy in Phase 1, skipped in Phase 2). Saves `services/<name>.json`.

```bash
uv run ch_setup.py --list           # all configured services
uv run ch_setup.py --show <name>    # review config (passwords masked)
```

To load from a pre-filled JSON instead of prompting:
```bash
uv run ch_setup.py --service <name> --from-json my_config.json
```

---

### Check status at any time

```bash
uv run ch_status.py                 # one-line summary per service
uv run ch_status.py <name>          # detail: phase, anchors, recent runs, next step
uv run ch_status.py <name> --logs   # include log file paths
```

---

### Phase 1 — Historical migration

```bash
# Always dry-run first (prints SQL, writes nothing)
uv run ch_migrate.py --service <name> --dry-run

# Pre-migration baseline (row counts, mutations check, no data movement)
uv run ch_migrate.py --service <name> --pre-check

# Run Phase 1
uv run ch_migrate.py --service <name>
```

Phase 1 runs: pre-checks → anchor recording → data transfer → row count validation.
Anchors are saved to `services/<name>.json` immediately after recording, before any data moves.

- **`remote_secure`:** DDL replication → parallel per-table `INSERT … SELECT FROM remoteSecure()`
  → MV recreation.
- **`backup_restore`:** `BACKUP DATABASE … TO <storage> ASYNC` on source → poll `system.backups`
  → `RESTORE DATABASE … FROM <storage> ASYNC` on target → poll. The restore recreates tables,
  views and MVs. Restored parts don't trigger MVs, so nothing is double-counted.

```bash
uv run ch_migrate.py --service <name> --method backup_restore   # override config method
uv run ch_migrate.py --service <name> --new-backup              # force a fresh snapshot
```

**If Phase 1 fails partway through (`remote_secure`):** re-run as-is. Tables where target
already matches source are skipped (resume). Failed tables were auto-truncated on failure,
so re-run starts clean without `--truncate-target`.

**If Phase 1 fails partway through (`backup_restore`):** a completed (or still-running) backup
is reused on re-run together with the anchors recorded for it, so Phase 2 still covers
everything written after the snapshot. A backup is not reused if any later Phase 1 run
recorded new anchors, or if `backup.storage` / `url` / `azure_container` changed. `RESTORE`
refuses non-empty target tables; if a restore failed partway, re-run with `--truncate-target`.
Use `--new-backup` to discard the old snapshot. A table that is missing or empty on the
target after the restore fails Phase 1. A backup or restore still running after
`backup.max_wait_hours` (default 24) stops Phase 1; re-run to resume waiting.

**Target already has data:** Phase 1 can truncate target tables (`--truncate-target`, and
for `remote_secure` also resume and failure cleanup). Since the direction is no longer
implied by hostnames, a run that finds data on the target asks you to type the target
hostname. In non-interactive runs, pass `--confirm-target-host <target_host>`. Phase 1 also
saves the source and target it ran with. Phase 2 and `--verify-cutover` abort if the config
no longer matches, so a source/target swap can't make Phase 2 delete production rows.

**For a complete fresh restart:**
```bash
uv run ch_migrate.py --service <name> --truncate-target
```

---

### Validate after Phase 1

```bash
uv run ch_validate.py --service <name>

# With closed-window checksum (strongest integrity check)
uv run ch_validate.py --service <name> \
  --window-start "YYYY-MM-DD HH:MM:SS" \
  --window-end   "YYYY-MM-DD HH:MM:SS"

# Save a report file
uv run ch_validate.py --service <name> --save-report
```

Checks: schema drift, engine match, row counts, checksums, Phase 2 gap coverage,
static table parity, MV double-count detection, query logging.

---

### Phase 2 — Delta catch-up

**Enable dual-write in your application first** (write to both source and target).

```bash
uv run ch_migrate.py --service <name> --phase2

# For tmux / nohup / non-interactive sessions, give the dual-write start explicitly:
uv run ch_migrate.py --service <name> --phase2 --confirm-dual-write \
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
uv run ch_validate.py --service <name> \
  --window-start "YYYY-MM-DD HH:MM:SS" \
  --window-end   "<phase1_anchor_timestamp>" \
  --save-report
```

All checks must pass before switching connection strings.

---

### Cutover

Switch your application write connection strings from source to target, then:

```bash
uv run ch_migrate.py --service <name> --verify-cutover
```

Checks: writes landing on target (last 5 min), source frozen, row count parity.
Updates phase to `cutover_complete` if all checks pass. Saves a run record.

**Quick post-cutover check only** (faster than full suite):
```bash
uv run ch_validate.py --service <name> --post-cutover
```

---

### Compare runs

```bash
# Auto-diff two most recent runs
uv run ch_validate.py --service <name> --diff-last

# Diff specific run files
uv run ch_validate.py --compare runs/<name>_A.json runs/<name>_B.json

# Save comparison report
uv run ch_validate.py --service <name> --diff-last --save-report
```

List all past runs for a service:
```bash
uv run ch_migrate.py --service <name> --list-runs
```

---

## Service config reference

```json
{
  "service": "my-service",
  "phase": "setup",
  "source": {
    "host": "<source_hostname>",
    "port": 8443,
    "user": "default",
    "password": "",
    "database": "default"
  },
  "target": {
    "host": "<target_hostname>",
    "port": 8443,
    "user": "default",
    "password": "",
    "database": "default"
  },
  "migration": {
    "method": "remote_secure",
    "table_workers": 5,
    "delta_window_hours": 1,
    "anchor_safety_buffer_hours": 1
  },
  "backup": {
    "storage": "s3",
    "url": "https://<bucket>.s3.<region>.amazonaws.com/<prefix>",
    "source_role_arn": "",
    "target_role_arn": "",
    "azure_container": "",
    "poll_interval_sec": 30,
    "max_wait_hours": 24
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
| `migration.method` | `remote_secure` or `backup_restore`. `--method` overrides it per run. |
| `backup.storage` | `s3`, `gcs` (via the S3 function with HMAC keys) or `azure`. |
| `backup.url` | Bucket URL prefix. Each backup goes to `<url>/<service>/<database>/<timestamp>`. |
| `backup.source_role_arn` / `target_role_arn` | Optional IAM role (`extra_credentials(role_arn=…)`). Only valid for a side hosted on AWS. A side without one uses `CH_BACKUP_ACCESS_KEY_ID` / `CH_BACKUP_SECRET_ACCESS_KEY`. |
| `backup.max_wait_hours` | Give up waiting on a BACKUP/RESTORE after this long (default 24). It keeps running server-side; a re-run resumes waiting. |
| `backup_state` | Written by Phase 1 (`backup_restore`). Tracks the snapshot and the anchors recorded for it. Do not edit. |
| `phase1_hosts` | Source and target Phase 1 ran with. Phase 2 and `--verify-cutover` refuse to run against different hosts. |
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

**Step 1 — Create schema on source**
```bash
clickhouse-client --host <source_host> --port 9440 --secure \
  --user default --password <pw> \
  --multiquery < fixture/01_create_schema.sql
```

**Step 2 — Load 1M initial rows** (timestamps Jan–Jun 2024)
```bash
export CH_SOURCE_HOST="<source_host>"
export CH_SOURCE_PASSWORD="<source_password>"
uv run fixture/02_initial_load.py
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
uv run ch_setup.py --service app-db-test \
  --from-json fixture/app_db_test_config.json

# Repeat for analytics_db:
uv run ch_setup.py --service analytics-db-test \
  --from-json fixture/analytics_db_test_config.json
```

**Step 4 — Run Phase 1**
```bash
uv run ch_migrate.py --service app-db-test --dry-run
uv run ch_migrate.py --service app-db-test
```

**Step 5 — Validate Phase 1**
```bash
uv run ch_validate.py --service app-db-test \
  --window-start "2024-01-01 00:00:00" \
  --window-end   "2024-06-01 00:00:00"
```

**Step 6 — Insert 500K incremental rows** (timestamps Jun–Sep 2024)

> ⚠️  Run this exactly once. Running it a second time inserts duplicate rows.

```bash
uv run fixture/03_incremental_load.py
```

This simulates late-arriving historical data still landing on the source after Phase 1.

**Step 7 — Run Phase 2 (delta catch-up)**
```bash
uv run ch_migrate.py --service app-db-test --phase2
```

**Step 8 — Verify end-to-end parity**
```bash
uv run fixture/04_verify_fixture.py \
  --src-host <source_host> --src-password <pw> \
  --tgt-host <target_host> --tgt-password <pw>

uv run ch_validate.py --service app-db-test
uv run ch_validate.py --service app-db-test --diff-last
```

### Live dual-write + cutover test

`fixture/05_live_writer.py` writes current-timestamp rows once a second, so you can rehearse
the real write-path transitions against live services (set `CH_SOURCE_*` and `CH_TARGET_*`):

```bash
uv run fixture/05_live_writer.py --mode source   # during Phase 1 — app writes to source only
uv run ch_migrate.py --service app-db-test

uv run fixture/05_live_writer.py --mode dual     # dual-write — app writes to both
uv run ch_migrate.py --service app-db-test --phase2 --confirm-dual-write
uv run ch_validate.py --service app-db-test

uv run fixture/05_live_writer.py --mode target   # cutover — app writes to target only
# wait > 2 minutes so the source reads as frozen
uv run ch_migrate.py --service app-db-test --verify-cutover
```

Stop one writer before starting the next. `--ledger <file>` appends per-side row totals on exit.

---

## Documentation

| Document | Location | Purpose |
|---|---|---|
| Migration Playbook | `docs/CH_GCP_to_AWS_Migration_Playbook.docx` | End-to-end operator guide (written for GCP→AWS, applies to any direction) |
| Changelog | `docs/CH_Migration_Toolkit_Changelog.docx` | Version history, all changes, open issues |
| Quick start | `RUNBOOK.md` | First steps if you just cloned this repo |

---

## Security notes

- `services/*.json` files are excluded from git — they contain plaintext passwords.
- Config files are written with mode 600 (owner read/write only).
- Config writes are atomic (temp file + rename) — no partial writes on crash.
- Passwords are redacted from all log output and dry-run SQL.
- remoteSecure() credentials are masked as `[HIDDEN]` in ClickHouse query_log on v25.12+.
- BACKUP/RESTORE storage secrets are redacted in logs and dry-run output. Prefer IAM role ARNs
  over access keys where the service runs on AWS.

---

## Known issues

See `docs/CH_Migration_Toolkit_Changelog.docx` for the full list. Current open items:

- Phase 2 `--resume` from a specific interrupted window position not yet implemented (R3-6)
- Checksum `ORDER BY` uses timestamp column only — non-deterministic on timestamp ties (R4-5)
- `datetime.utcnow()` is timezone-naive — document UTC requirement for ts columns (R4-6)
- Phase 1 validation flags live-table count deltas as hard failures; should be warnings (R1-5)
