package com.dsj.logmonitor.model;

/**
 * 滑动窗口输出指标：每 5 秒输出过去 1 分钟的 QPS 与平均响应时间。
 */
public class WindowMetrics {

    private long windowStart;         // 窗口起点（毫秒）
    private long windowEnd;           // 窗口终点（毫秒，exclusive）
    private double qps;               // 每秒查询率 = requestCount / windowSeconds
    private double avgResponseTimeMs; // 平均响应时间
    private long maxResponseTimeMs;
    private long minResponseTimeMs;
    private long requestCount;        // 窗口内请求总数
    private long errorCount;          // 5xx 错误数
    private double errorRate;         // 错误率

    public WindowMetrics() {
    }

    public WindowMetrics(long windowStart, long windowEnd, double qps, double avgResponseTimeMs,
                         long maxResponseTimeMs, long minResponseTimeMs, long requestCount,
                         long errorCount, double errorRate) {
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.qps = qps;
        this.avgResponseTimeMs = avgResponseTimeMs;
        this.maxResponseTimeMs = maxResponseTimeMs;
        this.minResponseTimeMs = minResponseTimeMs;
        this.requestCount = requestCount;
        this.errorCount = errorCount;
        this.errorRate = errorRate;
    }

    public long getWindowStart() { return windowStart; }
    public void setWindowStart(long windowStart) { this.windowStart = windowStart; }
    public long getWindowEnd() { return windowEnd; }
    public void setWindowEnd(long windowEnd) { this.windowEnd = windowEnd; }
    public double getQps() { return qps; }
    public void setQps(double qps) { this.qps = qps; }
    public double getAvgResponseTimeMs() { return avgResponseTimeMs; }
    public void setAvgResponseTimeMs(double avgResponseTimeMs) { this.avgResponseTimeMs = avgResponseTimeMs; }
    public long getMaxResponseTimeMs() { return maxResponseTimeMs; }
    public void setMaxResponseTimeMs(long maxResponseTimeMs) { this.maxResponseTimeMs = maxResponseTimeMs; }
    public long getMinResponseTimeMs() { return minResponseTimeMs; }
    public void setMinResponseTimeMs(long minResponseTimeMs) { this.minResponseTimeMs = minResponseTimeMs; }
    public long getRequestCount() { return requestCount; }
    public void setRequestCount(long requestCount) { this.requestCount = requestCount; }
    public long getErrorCount() { return errorCount; }
    public void setErrorCount(long errorCount) { this.errorCount = errorCount; }
    public double getErrorRate() { return errorRate; }
    public void setErrorRate(double errorRate) { this.errorRate = errorRate; }

    @Override
    public String toString() {
        return "WindowMetrics{window=[" + windowStart + "," + windowEnd + "), qps=" + qps
                + ", avgRt=" + avgResponseTimeMs + "ms, count=" + requestCount + "}";
    }
}
