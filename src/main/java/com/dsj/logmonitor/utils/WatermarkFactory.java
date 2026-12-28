package com.dsj.logmonitor.utils;

import com.dsj.logmonitor.model.AccessLog;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

import java.time.Duration;

/**
 * 乱序数据的 Watermark 生成策略。
 *
 * 日志生成器人为制造 ±5s 的事件时间乱序，因此采用
 * BoundedOutOfOrdernessWatermark：允许最多 5 秒乱序，
 * 同时设置 30 秒空闲超时，避免 Kafka 某分区暂时无数据时 Watermark 停滞。
 * 窗口另配置 10 秒 allowedLateness 接收轻微迟到数据（侧输出兜底）。
 */
public final class WatermarkFactory {

    private WatermarkFactory() {
    }

    public static WatermarkStrategy<AccessLog> boundedOutOfOrderness(
            int maxOutOfOrderSeconds, int idlenessSeconds) {
        return WatermarkStrategy
                .<AccessLog>forBoundedOutOfOrderness(Duration.ofSeconds(maxOutOfOrderSeconds))
                .withIdleness(Duration.ofSeconds(idlenessSeconds))
                .withTimestampAssigner((event, recordTimestamp) -> event.getEventTime());
    }
}
