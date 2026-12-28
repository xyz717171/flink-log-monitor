package com.dsj.logmonitor.function;

import com.dsj.logmonitor.model.WindowMetrics;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * 结合窗口元信息计算 QPS 与平均响应时间。
 * 窗口长度 60s、滑动步长 5s，因此每 5 秒输出一次过去 1 分钟的指标。
 */
public class WindowMetricsWindowFunction
        extends ProcessWindowFunction<WindowMetricsAggregate.Partial, WindowMetrics, String, TimeWindow> {

    @Override
    public void process(String key, Context context,
                        Iterable<WindowMetricsAggregate.Partial> elements,
                        Collector<WindowMetrics> out) {
        WindowMetricsAggregate.Partial p = elements.iterator().next();
        TimeWindow window = context.window();
        long windowSeconds = (window.getEnd() - window.getStart()) / 1000L;
        double qps = windowSeconds > 0 ? p.count / (double) windowSeconds : 0.0;
        double avgRt = p.count > 0 ? p.sumRt / (double) p.count : 0.0;
        double errorRate = p.count > 0 ? p.errorCount / (double) p.count : 0.0;
        out.collect(new WindowMetrics(
                window.getStart(), window.getEnd(), qps, avgRt,
                p.maxRt, p.minRt, p.count, p.errorCount, errorRate));
    }
}
