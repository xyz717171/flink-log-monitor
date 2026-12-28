package com.dsj.logmonitor.utils;

import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.model.AlertEvent;
import com.dsj.logmonitor.model.WindowMetrics;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * JSON 序列化与严格解析工具，用于侧输出脏数据分离。
 */
public final class JsonUtil {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private JsonUtil() {
    }

    /** 将对象序列化为单行 JSON。 */
    public static String toJson(Object obj) {
        try {
            return MAPPER.writeValueAsString(obj);
        } catch (Exception e) {
            throw new RuntimeException("JSON serialize failed", e);
        }
    }

    /**
     * 严格校验并解析访问日志。
     *
     * @return 合法日志对象；任意必填字段缺失或取值越界时返回 null（进入侧输出流）
     */
    public static AccessLog parseAccessLog(String line) {
        if (line == null || line.trim().isEmpty()) {
            return null;
        }
        try {
            JsonNode node = MAPPER.readTree(line);
            if (node == null || !node.isObject()) {
                return null;
            }
            long eventTime = node.path("event_time").asLong(-1L);
            String clientIp = node.path("client_ip").asText("");
            String requestPath = node.path("request_path").asText("");
            String httpMethod = node.path("http_method").asText("");
            int statusCode = node.path("status_code").asInt(-1);
            long responseTimeMs = node.path("response_time_ms").asLong(-1L);
            String traceId = node.path("trace_id").asText("");
            String userId = node.path("user_id").asText("");

            // 业务合法性校验：字段齐全、状态码与响应时间在合理范围
            if (eventTime <= 1577836800000L || eventTime > System.currentTimeMillis() + 600000L) {
                return null;
            }
            if (clientIp.isEmpty() || !clientIp.matches("\\d{1,3}(\\.\\d{1,3}){3}")) {
                return null;
            }
            if (!requestPath.startsWith("/") || requestPath.isEmpty()) {
                return null;
            }
            if (statusCode < 100 || statusCode > 599) {
                return null;
            }
            if (responseTimeMs < 0 || responseTimeMs > 600000L) {
                return null;
            }
            return new AccessLog(eventTime, clientIp, requestPath, httpMethod,
                    statusCode, responseTimeMs, traceId, userId);
        } catch (Exception e) {
            return null;
        }
    }

    public static String metricsToJson(WindowMetrics m) {
        return toJson(m);
    }

    public static String alertToJson(AlertEvent a) {
        return toJson(a);
    }
}
