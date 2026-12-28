package com.dsj.logmonitor;

import com.dsj.logmonitor.function.Continuous500Detector;
import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.model.AlertEvent;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.*;

/** 连续 500 异常检测器单元测试（含乱序事件与状态重置验证）。 */
public class Continuous500DetectorTest {

    @Test
    public void testConsecutive500AlertAndReset() throws Exception {
        Continuous500Detector detector = new Continuous500Detector(3, 60, 10);
        try (KeyedOneInputStreamOperatorTestHarness<String, AccessLog, AlertEvent> harness =
                     new KeyedOneInputStreamOperatorTestHarness<>(
                             new KeyedProcessOperator<>(detector),
                             AccessLog::getClientIp,
                             Types.STRING)) {
            harness.open();
            long base = System.currentTimeMillis();
            // 连续 3 次 500 -> 触发 1 次告警
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base, "10.0.0.1", "/api/a", "GET", 500, 1000, "t1", "U1"), base));
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 100, "10.0.0.1", "/api/a", "GET", 500, 1000, "t2", "U1"), base + 100));
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 200, "10.0.0.1", "/api/a", "GET", 500, 1000, "t3", "U1"), base + 200));
            List<StreamRecord<? extends AlertEvent>> alerts = harness.extractOutputStreamRecords();
            assertEquals(1, alerts.size());
            assertEquals("10.0.0.1", alerts.get(0).getValue().getClientIp());
            assertEquals(3, alerts.get(0).getValue().getConsecutive500Count());

            // 第 4 次 500 不应重复告警（alertSent 状态生效）
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 300, "10.0.0.1", "/api/a", "GET", 500, 1000, "t4", "U1"), base + 300));
            assertEquals(1, harness.extractOutputStreamRecords().size());

            // 200 重置计数，再到 3 次 500 应触发第 2 次告警
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 400, "10.0.0.1", "/api/a", "GET", 200, 100, "t5", "U1"), base + 400));
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 500, "10.0.0.1", "/api/a", "GET", 500, 1000, "t6", "U1"), base + 500));
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 600, "10.0.0.1", "/api/a", "GET", 500, 1000, "t7", "U1"), base + 600));
            assertEquals(1, harness.extractOutputStreamRecords().size());
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 700, "10.0.0.1", "/api/a", "GET", 500, 1000, "t8", "U1"), base + 700));
            assertEquals(2, harness.extractOutputStreamRecords().size());

            // 乱序旧事件应被忽略，不增加告警
            harness.processElement(new StreamRecord<>(
                    new AccessLog(base + 50, "10.0.0.1", "/api/a", "GET", 500, 1000, "t9", "U1"), base + 50));
            assertEquals(2, harness.extractOutputStreamRecords().size());
        }
    }
}
