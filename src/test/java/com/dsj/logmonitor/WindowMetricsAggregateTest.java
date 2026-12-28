package com.dsj.logmonitor;

import com.dsj.logmonitor.function.WindowMetricsAggregate;
import com.dsj.logmonitor.model.AccessLog;
import org.junit.Test;

import static org.junit.Assert.*;

/** 滑动窗口增量聚合函数单元测试。 */
public class WindowMetricsAggregateTest {

    @Test
    public void testAggregateAndMerge() {
        WindowMetricsAggregate fn = new WindowMetricsAggregate();
        long base = System.currentTimeMillis();
        WindowMetricsAggregate.Acc acc1 = fn.createAccumulator();
        fn.add(new AccessLog(base, "10.0.0.1", "/a", "GET", 200, 100, "t1", "U1"), acc1);
        fn.add(new AccessLog(base + 1, "10.0.0.2", "/b", "GET", 500, 300, "t2", "U2"), acc1);
        assertEquals(2L, fn.getResult(acc1).count);
        assertEquals(400L, fn.getResult(acc1).sumRt);
        assertEquals(100L, fn.getResult(acc1).minRt);
        assertEquals(300L, fn.getResult(acc1).maxRt);
        assertEquals(1L, fn.getResult(acc1).errorCount);

        WindowMetricsAggregate.Acc acc2 = fn.createAccumulator();
        fn.add(new AccessLog(base + 2, "10.0.0.3", "/c", "GET", 200, 200, "t3", "U3"), acc2);
        fn.merge(acc1, acc2);
        WindowMetricsAggregate.Partial p = fn.getResult(acc1);
        assertEquals(3L, p.count);
        assertEquals(600L, p.sumRt);
        assertEquals(1L, p.errorCount);
    }
}
