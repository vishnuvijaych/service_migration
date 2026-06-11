# Quick Start — I just cloned this, what do I do?

## 1. Install

```bash
pip install -r requirements.txt
```

## 2. Set credentials

Passwords never go into git. Set them as environment variables before running anything:

```bash
export CH_GCP_PASSWORD="your_gcp_service_password"
export CH_AWS_PASSWORD="your_aws_service_password"
```

Add these to your shell profile (`~/.zshrc` or `~/.bash_profile`) so they persist across sessions.

## 3. Configure your service

```bash
python ch_setup.py --service my-service
```

This prompts for hostnames, credentials, and database. Tests both connections. Auto-detects which tables have no timestamp column (static tables). Saves `services/my-service.json` — this file is excluded from git.

## 4. Check status any time

```bash
python ch_status.py                  # all services
python ch_status.py my-service       # one service with detail
```

## 5. Migrate

```bash
# Always dry-run first
python ch_migrate.py --service my-service --dry-run

# Phase 1 — historical migration
python ch_migrate.py --service my-service

# Phase 2 — delta catch-up (after enabling dual-write)
python ch_migrate.py --service my-service --phase2

# Post-cutover verification
python ch_migrate.py --service my-service --verify-cutover
```

## 6. Validate

```bash
python ch_validate.py --service my-service

# With closed-window checksum
python ch_validate.py --service my-service \
  --window-start "2024-01-01 00:00:00" \
  --window-end   "2024-06-01 00:00:00"
```

## Full documentation

See `docs/CH_GCP_to_AWS_Migration_Playbook.docx` for the complete step-by-step guide.

See `README.md` for the full command reference.

See `docs/CH_Migration_Toolkit_Changelog.docx` for version history and known issues.
