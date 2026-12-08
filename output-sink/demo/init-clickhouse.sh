#!/usr/bin/env bash
# در اولین اجرای دمو، جدول تست و کاربر محدود درج را می‌سازد.
# ورودی: مقادیر CLICKHOUSE_USER، CLICKHOUSE_PASSWORD و DEMO_WRITER_PASSWORD از Compose.
# خروجی: جدول cdr_metrics_demo و دسترسی خواندن و درج برای نویسندهٔ Spark.
set -Eeuo pipefail

clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
    --param_writer_password="$DEMO_WRITER_PASSWORD" --multiquery <<'SQL'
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
    rsrp_dbm Nullable(Int8)
)
ENGINE = ReplacingMergeTree
ORDER BY (cell_id, window_start);

CREATE USER IF NOT EXISTS cdr_demo_writer IDENTIFIED WITH sha256_password BY {writer_password:String};
GRANT SELECT, INSERT ON default.cdr_metrics_demo TO cdr_demo_writer;
GRANT SELECT ON system.clusters TO cdr_demo_writer;
GRANT SELECT ON system.columns TO cdr_demo_writer;
GRANT SELECT ON system.databases TO cdr_demo_writer;
GRANT SELECT ON system.macros TO cdr_demo_writer;
GRANT SELECT ON system.tables TO cdr_demo_writer;
SQL
