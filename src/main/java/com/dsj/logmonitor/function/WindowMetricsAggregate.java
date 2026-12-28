package com.dsj.logmonitor.function;

import com.dsj.logmonitor.model.AccessLog;
import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * 滑动窗口增量聚合累加器，避免窗口缓存全部原始日志，降低状态内存占用。
 */
public class WindowMetricsAggregate implements AggregateFunction<AccessLog, WindowMetricsAggregate.Acc, WindowMetricsAggregate.Partial> {

    public static class Acc {
        public long count = 0L;
        public long sumRt = 0L;
        public long minRt = Long.MAX_VALUE;
        public long maxRt = 0L;
        public long errorCount = 0L;
    }

    /** 增量聚合中间结果（作为 ProcessWindowFunction 输入）。 */
    public static class Partial {
        public long count;
        public long sumRt;
        public long minRt;
        public long maxRt;
        public long errorCount;

        public Partial() {
        }

        public Partial(long count, long sumRt, long minRt, long maxRt, long errorCount) {
            this.count = count;
            this.sumRt = sumRt;
            this.minRt = minRt;
            this.maxRt = maxRt;
            this.errorCount = errorCount;
        }
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    @Override
    public Acc add(AccessLog value, Acc acc) {
        acc.count += 1L;
        acc.sumRt += value.getResponseTimeMs();
        acc.minRt = Math.min(acc.minRt, value.getResponseTimeMs());
        acc.maxRt = Math.max(acc.maxRt, value.getResponseTimeMs());
        if (value.getStatusCode() >= 500) {
            acc.errorCount += 1L;
        }
        return acc;
    }

    @Override
    public Partial getResult(Acc acc) {
        return new Partial(acc.count, acc.sumRt, acc.minRt == Long.MAX_VALUE ? 0L : acc.minRt,
                acc.maxRt, acc.errorCount);
    }

    @Override
    public Acc merge(Acc a, Acc b) {
        a.count += b.count;
        a.sumRt += b.sumRt;
        a.minRt = Math.min(a.minRt, b.minRt);
        a.maxRt = Math.max(a.maxRt, b.maxRt);
        a.errorCount += b.errorCount;
        return a;
    }
}
