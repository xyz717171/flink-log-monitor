package com.dsj.logmonitor.sink;

import com.dsj.logmonitor.config.MonitorConfig;
import com.dsj.logmonitor.model.WindowMetrics;
import com.dsj.logmonitor.utils.JsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.util.HashMap;
import java.util.Map;

/**
 * 将滑动窗口指标写入 Redis（Hash 结构），供 Grafana / 实时大屏读取。
 * 写入采用幂等 HSET（key 含 windowEnd），重放 Checkpoint 时重复写入结果一致。
 */
public class RedisMetricsSink extends RichSinkFunction<WindowMetrics> {

    private final MonitorConfig cfg;
    private transient JedisPool pool;

    public RedisMetricsSink(MonitorConfig cfg) {
        this.cfg = cfg;
    }

    @Override
    public void open(Configuration parameters) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(8);
        poolConfig.setMaxIdle(4);
        String password = cfg.getRedisPassword();
        if (password == null || password.isEmpty()) {
            pool = new JedisPool(poolConfig, cfg.getRedisHost(), cfg.getRedisPort(), 2000);
        } else {
            pool = new JedisPool(poolConfig, cfg.getRedisHost(), cfg.getRedisPort(), 2000, password);
        }
    }

    @Override
    public void invoke(WindowMetrics m, Context context) {
        Map<String, String> fields = new HashMap<>();
        fields.put("window_start", String.valueOf(m.getWindowStart()));
        fields.put("window_end", String.valueOf(m.getWindowEnd()));
        fields.put("qps", String.format("%.3f", m.getQps()));
        fields.put("avg_response_time_ms", String.format("%.3f", m.getAvgResponseTimeMs()));
        fields.put("max_response_time_ms", String.valueOf(m.getMaxResponseTimeMs()));
        fields.put("min_response_time_ms", String.valueOf(m.getMinResponseTimeMs()));
        fields.put("request_count", String.valueOf(m.getRequestCount()));
        fields.put("error_count", String.valueOf(m.getErrorCount()));
        fields.put("error_rate", String.format("%.5f", m.getErrorRate()));

        try (Jedis jedis = pool.getResource()) {
            String key = "monitor:metrics:" + m.getWindowEnd();
            jedis.hset(key, fields);
            jedis.expire(key, cfg.getRedisKeyTtlSeconds());
            // 最新窗口快照，便于大屏直接 HGETALL monitor:metrics:latest
            jedis.hset("monitor:metrics:latest", fields);
            jedis.expire("monitor:metrics:latest", cfg.getRedisKeyTtlSeconds());
        }
    }

    @Override
    public void close() {
        if (pool != null) {
            pool.close();
        }
    }
}
