#!/usr/bin/env bash
# در اولین اجرای دمو، جدول تست و کاربر محدود درج را می‌سازد.
# ورودی: مقادیر CLICKHOUSE_USER، CLICKHOUSE_PASSWORD و DEMO_WRITER_PASSWORD از Compose.
# خروجی: جدول cdr_metrics_demo و دسترسی خواندن و درج برای نویسندهٔ Spark.
set -Eeuo pipefail

clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
    --param_writer_password="$DEMO_WRITER_PASSWORD" --param_reader_password="$DEMO_READER_PASSWORD" --multiquery <<'SQL'
CREATE TABLE IF NOT EXISTS default.cdr_metrics_demo
(
    cell_id String,
    window_start DateTime('UTC'),
    completed_calls UInt16,
    dropped_calls UInt16,
    failed_calls UInt16,
    region_id LowCardinality(String),
    technology LowCardinality(String),
    capacity_mbps UInt16,
    active Bool,
    latency_ms Nullable(UInt16),
    dl_mbps Nullable(UInt16),
    utilization_pct Nullable(UInt8),
    rsrp_dbm Nullable(Int8),
    source LowCardinality(String),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
ORDER BY (cell_id, window_start);

-- Dashboards read these views. FINAL keeps only the newest version of each window.
CREATE VIEW IF NOT EXISTS default.cdr_metrics_final AS
SELECT * FROM default.cdr_metrics_demo FINAL;

-- Alert: at least two adjacent minutes with >= 15 established calls and drop rate > 20%.
CREATE VIEW IF NOT EXISTS default.cdr_alert_windows AS
WITH w AS (SELECT cell_id, region_id, window_start, dropped_calls AS d,
                  completed_calls + dropped_calls AS est
           FROM default.cdr_metrics_demo FINAL),
     hot AS (SELECT * FROM w WHERE est >= 15 AND 100 * d / est > 20)
SELECT DISTINCT a.cell_id, a.region_id, a.window_start
FROM hot AS a INNER JOIN hot AS b ON a.cell_id = b.cell_id
WHERE b.window_start = a.window_start + INTERVAL 1 MINUTE
   OR b.window_start = a.window_start - INTERVAL 1 MINUTE;

CREATE USER IF NOT EXISTS cdr_demo_writer IDENTIFIED WITH sha256_password BY {writer_password:String};
GRANT SELECT, INSERT ON default.cdr_metrics_demo TO cdr_demo_writer;
GRANT SELECT ON default.cdr_metrics_final TO cdr_demo_writer;
GRANT SELECT ON default.cdr_alert_windows TO cdr_demo_writer;
GRANT SELECT ON system.clusters TO cdr_demo_writer;
GRANT SELECT ON system.columns TO cdr_demo_writer;
GRANT SELECT ON system.databases TO cdr_demo_writer;
GRANT SELECT ON system.macros TO cdr_demo_writer;
GRANT SELECT ON system.tables TO cdr_demo_writer;

-- Read-only user for Grafana and the API. Views run with the caller's rights, so it also reads the table.
CREATE USER IF NOT EXISTS cdr_demo_reader IDENTIFIED WITH sha256_password BY {reader_password:String};
GRANT SELECT ON default.cdr_metrics_demo TO cdr_demo_reader;
GRANT SELECT ON default.cdr_metrics_final TO cdr_demo_reader;
GRANT SELECT ON default.cdr_alert_windows TO cdr_demo_reader;
GRANT SELECT ON system.databases TO cdr_demo_reader;
GRANT SELECT ON system.tables TO cdr_demo_reader;
GRANT SELECT ON system.columns TO cdr_demo_reader;
SQL
