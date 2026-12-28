-- ============================================================================
-- ClickHouse 实时监控结果表与告警历史表
-- ============================================================================
CREATE DATABASE IF NOT EXISTS monitor;

-- 窗口指标表：使用 ReplacingMergeTree(window_end) 保证 Checkpoint 重放写入幂等
CREATE TABLE IF NOT EXISTS monitor.window_metrics
(
    window_start       DateTime64(3, 'Asia/Shanghai'),
    window_end         DateTime64(3, 'Asia/Shanghai'),
    qps                Float64,
    avg_response_time_ms Float64,
    max_response_time_ms UInt64,
    min_response_time_ms UInt64,
    request_count      UInt64,
    error_count        UInt64,
    error_rate         Float64
)
ENGINE = ReplacingMergeTree(window_end)
PARTITION BY toYYYYMM(window_start)
ORDER BY (window_start, window_end);

-- 告警事件表
CREATE TABLE IF NOT EXISTS monitor.alert_events
(
    alert_time           DateTime64(3, 'Asia/Shanghai'),
    client_ip            String,
    consecutive_500_count UInt32,
    first_error_time     DateTime64(3, 'Asia/Shanghai'),
    last_error_time      DateTime64(3, 'Asia/Shanghai'),
    request_path         String,
    rule                 String,
    message              String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(alert_time)
ORDER BY (alert_time, client_ip);
