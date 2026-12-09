# Fixture

Self-contained test setup for the migration toolkit. Requires two live
ClickHouse Cloud services (any cloud or region, either direction).

See the **Test fixture** section in the root `README.md` for the full walkthrough.

## Files

| File | Purpose |
|---|---|
| `01_create_schema.sql` | Creates `app_db` and `analytics_db` with 6 tables on the source service |
| `02_initial_load.py` | Loads 1M rows (timestamps Jan–Jun 2024) |
| `03_incremental_load.py` | Inserts 500K rows (timestamps Jun–Sep 2024) — run exactly once |
| `04_verify_fixture.py` | Compares row counts on source and/or target at any point |
| `app_db_test_config.json` | Config template for the `app_db` service — fill in hostnames |
| `analytics_db_test_config.json` | Config template for the `analytics_db` service |

## What is being tested

The fixture is designed to exercise every code path in the toolkit:

- **Static table detection** — `config` and `dimensions` have no timestamp column
- **Per-table delta_column** — `sessions` uses `started_at`, not `created_at`
- **High-velocity catch-up** — `events` and `pageviews` receive 470K of the 500K incremental rows
- **Two separate databases** — tests that the toolkit handles multi-database services correctly
- **ReplacingMergeTree** — `events` and `pageviews` use this engine, which deduplicates on FINAL

## Credentials

Set via environment variables before running any fixture script:

```bash
export CH_SOURCE_HOST="<gcp_hostname>"
export CH_SOURCE_PASSWORD="<gcp_password>"
export CH_TARGET_HOST="<aws_hostname>"      # for 04_verify_fixture.py
export CH_TARGET_PASSWORD="<aws_password>"  # for 04_verify_fixture.py
```
