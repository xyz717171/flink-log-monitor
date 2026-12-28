package com.dsj.logmonitor.model;

/**
 * 标准化后的服务器访问日志（Flink POJO，供事件时间提取与状态序列化）。
 */
public class AccessLog {

    private long eventTime;          // 事件时间（毫秒时间戳），Watermark 依据
    private String clientIp;         // 客户端 IP，告警分组键
    private String requestPath;      // 请求路径
    private String httpMethod;       // GET/POST/PUT/DELETE
    private int statusCode;          // HTTP 状态码
    private long responseTimeMs;     // 响应时间（毫秒）
    private String traceId;          // 链路追踪 ID
    private String userId;           // 用户 ID（可为空）

    public AccessLog() {
    }

    public AccessLog(long eventTime, String clientIp, String requestPath, String httpMethod,
                     int statusCode, long responseTimeMs, String traceId, String userId) {
        this.eventTime = eventTime;
        this.clientIp = clientIp;
        this.requestPath = requestPath;
        this.httpMethod = httpMethod;
        this.statusCode = statusCode;
        this.responseTimeMs = responseTimeMs;
        this.traceId = traceId;
        this.userId = userId;
    }

    public long getEventTime() { return eventTime; }
    public void setEventTime(long eventTime) { this.eventTime = eventTime; }
    public String getClientIp() { return clientIp; }
    public void setClientIp(String clientIp) { this.clientIp = clientIp; }
    public String getRequestPath() { return requestPath; }
    public void setRequestPath(String requestPath) { this.requestPath = requestPath; }
    public String getHttpMethod() { return httpMethod; }
    public void setHttpMethod(String httpMethod) { this.httpMethod = httpMethod; }
    public int getStatusCode() { return statusCode; }
    public void setStatusCode(int statusCode) { this.statusCode = statusCode; }
    public long getResponseTimeMs() { return responseTimeMs; }
    public void setResponseTimeMs(long responseTimeMs) { this.responseTimeMs = responseTimeMs; }
    public String getTraceId() { return traceId; }
    public void setTraceId(String traceId) { this.traceId = traceId; }
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    @Override
    public String toString() {
        return "AccessLog{eventTime=" + eventTime + ", ip='" + clientIp + "', path='" + requestPath
                + "', status=" + statusCode + ", rt=" + responseTimeMs + "ms}";
    }
}
