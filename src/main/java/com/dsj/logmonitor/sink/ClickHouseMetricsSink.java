package com.dsj.logmonitor.sink;

import com.dsj.logmonitor.config.MonitorConfig;
import com.dsj.logmonitor.model.WindowMetrics;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/**
 * 将窗口指标写入 ClickHouse（ReplacingMergeTree 幂等去重），供 Grafana 折线图查询。
 */
public class ClickHouseMetricsSink extends RichSinkFunction<WindowMetrics> {

    private static final String INSERT_SQL =
            "INSERT INTO monitor.window_metrics (window_start, window_end, qps, avg_response_time_ms, "
                    + "max_response_time_ms, min_response_time_ms, request_count, error_count, error_rate) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private final MonitorConfig cfg;
    private transient Connection connection;
    private transient PreparedStatement stmt;

    public ClickHouseMetricsSink(MonitorConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        Class.forName("com.clickhouse.jdbc.ClickHouseDriver");
        connection = DriverManager.getConnection(
                cfg.getClickHouseUrl(), cfg.getClickHouseUser(), cfg.getClickHousePassword());
        stmt = connection.prepareStatement(INSERT_SQL);
    }

    @Override
    public void invoke(WindowMetrics m, Context context) throws SQLException {
        stmt.setLong(1, m.getWindowStart());
        stmt.setLong(2, m.getWindowEnd());
        stmt.setDouble(3, m.getQps());
        stmt.setDouble(4, m.getAvgResponseTimeMs());
        stmt.setLong(5, m.getMaxResponseTimeMs());
        stmt.setLong(6, m.getMinResponseTimeMs());
        stmt.setLong(7, m.getRequestCount());
        stmt.setLong(8, m.getErrorCount());
        stmt.setDouble(9, m.getErrorRate());
        stmt.executeUpdate();
    }

    @Override
    public void close() throws Exception {
        if (stmt != null) stmt.close();
        if (connection != null) connection.close();
    }
}
