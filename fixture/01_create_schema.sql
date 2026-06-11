-- =============================================================
-- 01_create_schema.sql
--
-- Run on the SOURCE (GCP) service ONLY.
-- Creates two databases, each with 3 tables:
--
--   app_db
--     events   — ReplacingMergeTree, has created_at  (high-velocity)
--     users    — MergeTree, has created_at            (low-velocity)
--     config   — MergeTree, NO timestamp              (static)
--
--   analytics_db
--     pageviews  — ReplacingMergeTree, has created_at (high-velocity)
--     sessions   — MergeTree, has created_at          (low-velocity)
--     dimensions — MergeTree, NO timestamp            (static)
--
-- Run with:
--   clickhouse-client --host <gcp_host> --port 9440 --secure \
--     --user default --password <pw> \
--     --multiquery < 01_create_schema.sql
-- =============================================================


-- ── app_db ────────────────────────────────────────────────────

CREATE DATABASE IF NOT EXISTS app_db;

-- High-velocity event stream. ReplacingMergeTree to test MV
-- interaction and deduplication with FINAL.
CREATE TABLE IF NOT EXISTS app_db.events (
    event_id     UUID         DEFAULT generateUUIDv4(),
    user_id      UInt32,
    session_id   UUID,
    event_type   LowCardinality(String),
    page         String,
    properties   String,
    created_at   DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (user_id, event_id)
SETTINGS index_granularity = 8192;


-- Low-velocity user profiles. Receives occasional updates but
-- is mostly written once at registration.
CREATE TABLE IF NOT EXISTS app_db.users (
    user_id      UInt32,
    email        String,
    plan         LowCardinality(String),
    country      LowCardinality(String),
    created_at   DateTime64(3, 'UTC'),
    updated_at   DateTime64(3, 'UTC')
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(created_at)
ORDER BY user_id
SETTINGS index_granularity = 8192;


-- Static config/lookup table. NO timestamp column.
-- Tests the static table detection and handling path.
CREATE TABLE IF NOT EXISTS app_db.config (
    key      String,
    value    String,
    category LowCardinality(String),
    enabled  UInt8
)
ENGINE = MergeTree()
ORDER BY key
SETTINGS index_granularity = 8192;


-- ── analytics_db ─────────────────────────────────────────────

CREATE DATABASE IF NOT EXISTS analytics_db;

-- High-velocity page view stream.
CREATE TABLE IF NOT EXISTS analytics_db.pageviews (
    view_id     UUID        DEFAULT generateUUIDv4(),
    session_id  UUID,
    user_id     UInt32,
    url         String,
    referrer    String,
    duration_ms UInt32,
    created_at  DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(created_at)
ORDER BY (user_id, view_id)
SETTINGS index_granularity = 8192;


-- Session aggregates. Lower velocity than pageviews.
CREATE TABLE IF NOT EXISTS analytics_db.sessions (
    session_id   UUID,
    user_id      UInt32,
    started_at   DateTime64(3, 'UTC'),
    ended_at     Nullable(DateTime64(3, 'UTC')),
    page_count   UInt16,
    country      LowCardinality(String)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(started_at)
ORDER BY (user_id, session_id)
SETTINGS index_granularity = 8192;


-- Static dimension table. NO timestamp column.
CREATE TABLE IF NOT EXISTS analytics_db.dimensions (
    dim_key    String,
    dim_value  String,
    dim_group  LowCardinality(String),
    sort_order UInt16
)
ENGINE = MergeTree()
ORDER BY (dim_group, dim_key)
SETTINGS index_granularity = 8192;
