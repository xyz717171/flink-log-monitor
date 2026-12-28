package com.dsj.logmonitor.model;

/**
 * 异常告警事件：同一 IP 连续 N 次 HTTP 500 时触发。
 */
public class AlertEvent {

    private long alertTime;             // 告警生成时间（毫秒）
    private String clientIp;            // 异常 IP
    private int consecutive500Count;    // 连续 500 次数
    private long firstErrorTime;        // 首次 500 事件时间
    private long lastErrorTime;         // 最近一次 500 事件时间
    private String requestPath;         // 触发告警的请求路径
    private String rule;                // 命中的规则名
    private String message;             // 可读告警描述

    public AlertEvent() {
    }

    public AlertEvent(long alertTime, String clientIp, int consecutive500Count,
                      long firstErrorTime, long lastErrorTime, String requestPath,
                      String rule, String message) {
        this.alertTime = alertTime;
        this.clientIp = clientIp;
        this.consecutive500Count = consecutive500Count;
        this.firstErrorTime = firstErrorTime;
        this.lastErrorTime = lastErrorTime;
        this.requestPath = requestPath;
        this.rule = rule;
        this.message = message;
    }

    public long getAlertTime() { return alertTime; }
    public void setAlertTime(long alertTime) { this.alertTime = alertTime; }
    public String getClientIp() { return clientIp; }
    public void setClientIp(String clientIp) { this.clientIp = clientIp; }
    public int getConsecutive500Count() { return consecutive500Count; }
    public void setConsecutive500Count(int consecutive500Count) { this.consecutive500Count = consecutive500Count; }
    public long getFirstErrorTime() { return firstErrorTime; }
    public void setFirstErrorTime(long firstErrorTime) { this.firstErrorTime = firstErrorTime; }
    public long getLastErrorTime() { return lastErrorTime; }
    public void setLastErrorTime(long lastErrorTime) { this.lastErrorTime = lastErrorTime; }
    public String getRequestPath() { return requestPath; }
    public void setRequestPath(String requestPath) { this.requestPath = requestPath; }
    public String getRule() { return rule; }
    public void setRule(String rule) { this.rule = rule; }
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }

    @Override
    public String toString() {
        return "AlertEvent{ip='" + clientIp + "', rule='" + rule + "', count=" + consecutive500Count
                + ", message='" + message + "'}";
    }
}
