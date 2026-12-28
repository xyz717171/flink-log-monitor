package com.dsj.logmonitor.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * 系统全局配置，从 classpath:application.properties 读取，支持 -D 系统属性覆盖。
 */
public class MonitorConfig {

    private final Properties props = new Properties();

    public MonitorConfig() {
        try (InputStream in = MonitorConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (in != null) {
                props.load(in);
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load application.properties", e);
        }
    }

    public String get(String key, String defaultValue) {
        // 优先级：环境变量 MONITOR_<KEY> > JVM -D 系统属性 > application.properties
        String envKey = "MONITOR_" + key.replace('.', '_').toUpperCase();
        String envVal = System.getenv(envKey);
        if (envVal != null && !envVal.isEmpty()) {
            return envVal;
        }
        return System.getProperty(key, props.getProperty(key, defaultValue));
    }

    public int getInt(String key, int defaultValue) {
        return Integer.parseInt(get(key, String.valueOf(defaultValue)));
    }

    public long getLong(String key, long defaultValue) {
        return Long.parseLong(get(key, String.valueOf(defaultValue)));
    }

    public double getDouble(String key, double defaultValue) {
        return Double.parseDouble(get(key, String.valueOf(defaultValue)));
    }

    public String getKafkaBootstrapServers() { return get("kafka.bootstrap.servers", "localhost:9092"); }
    public String getInputTopic() { return get("kafka.input.topic", "server-access-log"); }
    public String getDirtyTopic() { return get("kafka.dirty.topic", "server-access-log-dirty"); }
    public String getLateTopic() { return get("kafka.late.topic", "server-access-log-late"); }
    public String getAlertTopic() { return get("kafka.alert.topic", "server-access-alert"); }
    public String getConsumerGroup() { return get("kafka.consumer.group", "flink-log-monitor"); }

    public int getMaxOutOfOrderSeconds() { return getInt("watermark.max.out.of.order.seconds", 5); }
    public int getIdlenessSeconds() { return getInt("watermark.idleness.seconds", 30); }
    public int getWindowSizeSeconds() { return getInt("window.size.seconds", 60); }
    public int getWindowSlideSeconds() { return getInt("window.slide.seconds", 5); }
    public int getAllowedLatenessSeconds() { return getInt("window.allowed.lateness.seconds", 10); }

    public int getConsecutive500Threshold() { return getInt("alert.consecutive.500.threshold", 3); }
    public int getStateTtlMinutes() { return getInt("alert.state.ttl.minutes", 10); }
    public int getMaxGapSeconds() { return getInt("alert.same.ip.max.gap.seconds", 60); }

    public long getCheckpointIntervalMs() { return getLong("checkpoint.interval.ms", 10000L); }
    public long getCheckpointMinPauseMs() { return getLong("checkpoint.min.pause.ms", 5000L); }
    public long getCheckpointTimeoutMs() { return getLong("checkpoint.timeout.ms", 60000L); }
    public String getCheckpointDir() { return get("checkpoint.dir", "file:///tmp/flink-checkpoints/log-monitor"); }

    public String getRedisHost() { return get("redis.host", "localhost"); }
    public int getRedisPort() { return getInt("redis.port", 6379); }
    public String getRedisPassword() { return get("redis.password", ""); }
    public int getRedisKeyTtlSeconds() { return getInt("redis.key.ttl.seconds", 3600); }

    public String getClickHouseUrl() { return get("clickhouse.url", "jdbc:ch://localhost:8123/default"); }
    public String getClickHouseUser() { return get("clickhouse.user", "default"); }
    public String getClickHousePassword() { return get("clickhouse.password", ""); }

    public int getProducerRate() { return getInt("producer.rate.per.second", 800); }
    public int getProducerDurationSeconds() { return getInt("producer.duration.seconds", 0); }
    public double getProducerDirtyRatio() { return getDouble("producer.dirty.ratio", 0.03); }
    public double getProducerBurstProbability() { return getDouble("producer.burst.probability", 0.02); }
}
