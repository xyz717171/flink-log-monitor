package com.dsj.logmonitor.sink;

import com.dsj.logmonitor.config.MonitorConfig;
import com.dsj.logmonitor.model.AlertEvent;
import com.dsj.logmonitor.utils.JsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;

/**
 * 告警落地：日志输出 + Redis 最近告警列表 + ClickHouse 告警历史表。
 */
public class AlertSink extends RichSinkFunction<AlertEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(AlertSink.class);
    private static final String INSERT_SQL =
            "INSERT INTO monitor.alert_events (alert_time, client_ip, consecutive_500_count, "
                    + "first_error_time, last_error_time, request_path, rule, message) "
                    + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

    private final MonitorConfig cfg;
    private transient JedisPool jedisPool;
    private transient Connection chConnection;
    private transient PreparedStatement chStmt;

    public AlertSink(MonitorConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        String password = cfg.getRedisPassword();
        if (password == null || password.isEmpty()) {
            jedisPool = new JedisPool(poolConfig, cfg.getRedisHost(), cfg.getRedisPort(), 2000);
        } else {
            jedisPool = new JedisPool(poolConfig, cfg.getRedisHost(), cfg.getRedisPort(), 2000, password);
        }
        Class.forName("com.clickhouse.jdbc.ClickHouseDriver");
        chConnection = DriverManager.getConnection(
                cfg.getClickHouseUrl(), cfg.getClickHouseUser(), cfg.getClickHousePassword());
        chStmt = chConnection.prepareStatement(INSERT_SQL);
    }

    @Override
    public void invoke(AlertEvent alert, Context context) throws Exception {
        String json = JsonUtil.alertToJson(alert);
        LOG.warn("ALERT TRIGGERED: {}", json);

        // Redis 保留最近 100 条告警，供 Grafana 表格面板展示
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.lpush("monitor:alerts", json);
            jedis.ltrim("monitor:alerts", 0, 99);
        }

        // ClickHouse 持久化告警历史
        chStmt.setLong(1, alert.getAlertTime());
        chStmt.setString(2, alert.getClientIp());
        chStmt.setInt(3, alert.getConsecutive500Count());
        chStmt.setLong(4, alert.getFirstErrorTime());
        chStmt.setLong(5, alert.getLastErrorTime());
        chStmt.setString(6, alert.getRequestPath());
        chStmt.setString(7, alert.getRule());
        chStmt.setString(8, alert.getMessage());
        chStmt.executeUpdate();
    }

    @Override
    public void close() throws Exception {
        if (chStmt != null) chStmt.close();
        if (chConnection != null) chConnection.close();
        if (jedisPool != null) jedisPool.close();
    }
}
