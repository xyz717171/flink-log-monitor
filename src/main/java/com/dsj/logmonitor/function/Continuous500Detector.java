package com.dsj.logmonitor.function;

import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.model.AlertEvent;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * 基于 KeyedProcessFunction + ValueState 检测「同一 IP 连续 N 次 HTTP 500」异常。
 *
 * 状态设计（均由 RocksDB StateBackend 管理并纳入 Checkpoint）：
 *  - consecutiveState：当前连续 500 次数；
 *  - lastEventTimeState：该 IP 最近一次处理事件的时间（用于忽略乱序旧事件、判断超时重置）；
 *  - firstErrorTimeState：本轮连续 500 的首个事件时间；
 *  - alertSentState：本轮是否已触发告警，防止同一波故障重复告警。
 *
 * 状态 TTL = 10 分钟，避免长期不活跃的 IP 造成状态无限膨胀。
 */
public class Continuous500Detector extends KeyedProcessFunction<String, AccessLog, AlertEvent> {

    private final int threshold;
    private final int maxGapSeconds;
    private final int stateTtlMinutes;

    private transient ValueState<Integer> consecutiveState;
    private transient ValueState<Long> lastEventTimeState;
    private transient ValueState<Long> firstErrorTimeState;
    private transient ValueState<Boolean> alertSentState;

    public Continuous500Detector(int threshold, int maxGapSeconds, int stateTtlMinutes) {
        if (threshold < 1) {
            throw new IllegalArgumentException("threshold must >= 1");
        }
        this.threshold = threshold;
        this.maxGapSeconds = maxGapSeconds;
        this.stateTtlMinutes = stateTtlMinutes;
    }

    @Override
    public void open(Configuration parameters) {
        StateTtlConfig ttlConfig = StateTtlConfig
                .newBuilder(Time.minutes(stateTtlMinutes))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .cleanupIncrementally(100, false)
                .build();

        ValueStateDescriptor<Integer> consecutiveDesc =
                new ValueStateDescriptor<>("consecutive-500", Integer.class);
        consecutiveDesc.enableTimeToLive(ttlConfig);
        consecutiveState = getRuntimeContext().getState(consecutiveDesc);

        ValueStateDescriptor<Long> lastTimeDesc =
                new ValueStateDescriptor<>("last-event-time", Long.class);
        lastTimeDesc.enableTimeToLive(ttlConfig);
        lastEventTimeState = getRuntimeContext().getState(lastTimeDesc);

        ValueStateDescriptor<Long> firstErrorDesc =
                new ValueStateDescriptor<>("first-error-time", Long.class);
        firstErrorDesc.enableTimeToLive(ttlConfig);
        firstErrorTimeState = getRuntimeContext().getState(firstErrorDesc);

        ValueStateDescriptor<Boolean> alertSentDesc =
                new ValueStateDescriptor<>("alert-sent", Boolean.class);
        alertSentDesc.enableTimeToLive(ttlConfig);
        alertSentState = getRuntimeContext().getState(alertSentDesc);
    }

    @Override
    public void processElement(AccessLog log, Context ctx, Collector<AlertEvent> out) throws Exception {
        long eventTime = log.getEventTime();
        Long lastTime = lastEventTimeState.value();
        // 乱序到达的旧事件不参与连续序列判定，保证状态推进的单调性
        if (lastTime != null && eventTime < lastTime) {
            return;
        }
        lastEventTimeState.update(eventTime);

        if (log.getStatusCode() != 500) {
            reset();
            return;
        }

        int count = consecutiveState.value() == null ? 0 : consecutiveState.value();
        Long firstErrorTime = firstErrorTimeState.value();
        // 两次 500 间隔过大，视为不同故障波次，重新计数
        if (firstErrorTime != null && (eventTime - firstErrorTime) > maxGapSeconds * 1000L) {
            count = 0;
            firstErrorTime = null;
            alertSentState.update(false);
        }
        if (count == 0) {
            firstErrorTime = eventTime;
            firstErrorTimeState.update(eventTime);
        }
        count += 1;
        consecutiveState.update(count);

        boolean alertSent = Boolean.TRUE.equals(alertSentState.value());
        if (count >= threshold && !alertSent) {
            String rule = "CONSECUTIVE_" + threshold + "_HTTP_500";
            String message = "IP " + log.getClientIp() + " 连续 " + count
                    + " 次返回 HTTP 500，路径 " + log.getRequestPath();
            out.collect(new AlertEvent(eventTime, log.getClientIp(), count,
                    firstErrorTime == null ? eventTime : firstErrorTime,
                    eventTime, log.getRequestPath(), rule, message));
            alertSentState.update(true);
        }
    }

    private void reset() throws Exception {
        consecutiveState.update(0);
        firstErrorTimeState.clear();
        alertSentState.update(false);
    }
}
