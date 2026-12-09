# Quick Start — I just cloned this, what do I do?

## 1. Install

```bash
uv sync
```

## 2. Set credentials

Passwords never go into git. Copy the template and fill it in (`.env` is gitignored):

```bash
cp .env.example .env
```

Then run every command with `uv run --env-file .env …`, or export the variables yourself:
`CH_SOURCE_PASSWORD` and `CH_TARGET_PASSWORD`, plus `CH_BACKUP_*` for `backup_restore`.

## 3. Configure your service

```bash
uv run ch_setup.py --service my-service
```

This prompts for hostnames, credentials, database, and the Phase 1 method (`remote_secure` or `backup_restore`). Tests both connections. Auto-detects which tables have no timestamp column (static tables). Saves `services/my-service.json` — this file is excluded from git.

## 4. Check status any time

```bash
uv run ch_status.py                  # all services
uv run ch_status.py my-service       # one service with detail
```

## 5. Migrate

```bash
# Always dry-run first
uv run ch_migrate.py --service my-service --dry-run

# Phase 1 — historical migration (method from config)
uv run ch_migrate.py --service my-service

# ...or force a method for this run
uv run ch_migrate.py --service my-service --method backup_restore

# Phase 2 — delta catch-up (after enabling dual-write)
uv run ch_migrate.py --service my-service --phase2

# Post-cutover verification
uv run ch_migrate.py --service my-service --verify-cutover
```

## 6. Validate

```bash
uv run ch_validate.py --service my-service

# With closed-window checksum
uv run ch_validate.py --service my-service \
  --window-start "2024-01-01 00:00:00" \
  --window-end   "2024-06-01 00:00:00"
```

## Full documentation

See `docs/CH_GCP_to_AWS_Migration_Playbook.docx` for the complete step-by-step guide.

See `README.md` for the full command reference.

See `docs/CH_Migration_Toolkit_Changelog.docx` for version history and known issues.
