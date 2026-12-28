package com.dsj.logmonitor.job;

import com.dsj.logmonitor.config.MonitorConfig;
import com.dsj.logmonitor.function.Continuous500Detector;
import com.dsj.logmonitor.function.LogParseFlatMap;
import com.dsj.logmonitor.function.WindowMetricsAggregate;
import com.dsj.logmonitor.function.WindowMetricsWindowFunction;
import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.model.AlertEvent;
import com.dsj.logmonitor.model.WindowMetrics;
import com.dsj.logmonitor.sink.AlertSink;
import com.dsj.logmonitor.sink.ClickHouseMetricsSink;
import com.dsj.logmonitor.sink.DirtyLogKafkaSinkFactory;
import com.dsj.logmonitor.sink.RedisMetricsSink;
import com.dsj.logmonitor.utils.CheckpointConfigurer;
import com.dsj.logmonitor.utils.JsonUtil;
import com.dsj.logmonitor.utils.WatermarkFactory;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.OutputTag;

/**
 * 主作业：实时日志监控与异常检测。
 *
 * 数据流：
 *   Kafka(server-access-log)
 *     -> [ProcessFunction 解析 + 侧输出脏数据]
 *          |- 侧输出 -> Kafka(server-access-log-dirty)
 *          `- 主流 -> [事件时间 Watermark(允许 5s 乱序)]
 *               |- keyBy("global") -> 60s/5s 滑动窗口 -> QPS、平均响应时间 -> Redis + ClickHouse
 *               `- keyBy(clientIp) -> 连续 N 次 HTTP 500 检测(ValueState) -> 告警 Redis + ClickHouse
 *
 * 提交示例：
 *   flink run -c com.dsj.logmonitor.job.RealtimeLogMonitorJob \
 *     target/flink-log-monitor-1.0.0-jar-with-dependencies.jar
 */
public class RealtimeLogMonitorJob {

    /** 超过 allowedLateness 的迟到数据侧输出标签。 */
    public static final OutputTag<AccessLog> LATE_TAG = new OutputTag<AccessLog>("late-log") {
    };

    public static void main(String[] args) throws Exception {
        MonitorConfig cfg = new MonitorConfig();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        CheckpointConfigurer.configure(env, cfg);

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers(cfg.getKafkaBootstrapServers())
                .setTopics(cfg.getInputTopic())
                .setGroupId(cfg.getConsumerGroup())
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .uid("kafka-source");

        // 1) 实时 ETL：脏数据通过侧输出分流到独立 Kafka Topic
        SingleOutputStreamOperator<AccessLog> parsed = raw
                .process(new LogParseFlatMap())
                .name("parse-and-clean")
                .uid("parse-and-clean");

        parsed.getSideOutput(LogParseFlatMap.DIRTY_TAG)
                .sinkTo(DirtyLogKafkaSinkFactory.create(cfg, cfg.getDirtyTopic(), "dirty-log-"))
                .name("dirty-kafka-sink")
                .uid("dirty-kafka-sink");

        // 2) 事件时间 + 有界乱序 Watermark（带空闲分区检测）
        DataStream<AccessLog> timed = parsed
                .assignTimestampsAndWatermarks(WatermarkFactory.boundedOutOfOrderness(
                        cfg.getMaxOutOfOrderSeconds(), cfg.getIdlenessSeconds()))
                .name("assign-watermark")
                .uid("assign-watermark");

        // 3) 滑动窗口：每 5 秒输出过去 60 秒的 QPS 与平均响应时间
        SingleOutputStreamOperator<WindowMetrics> metrics = timed
                .keyBy(log -> "global")
                .window(SlidingEventTimeWindows.of(
                        Time.seconds(cfg.getWindowSizeSeconds()),
                        Time.seconds(cfg.getWindowSlideSeconds())))
                .allowedLateness(Time.seconds(cfg.getAllowedLatenessSeconds()))
                .sideOutputLateData(LATE_TAG)
                .aggregate(new WindowMetricsAggregate(), new WindowMetricsWindowFunction())
                .name("sliding-window-metrics")
                .uid("sliding-window-metrics");

        metrics.getSideOutput(LATE_TAG)
                .map(JsonUtil::toJson).returns(String.class)
                .sinkTo(DirtyLogKafkaSinkFactory.create(cfg, cfg.getLateTopic(), "late-log-"))
                .name("late-kafka-sink")
                .uid("late-kafka-sink");

        metrics.addSink(new RedisMetricsSink(cfg)).name("redis-metrics-sink").uid("redis-metrics-sink");
        metrics.addSink(new ClickHouseMetricsSink(cfg)).name("clickhouse-metrics-sink").uid("clickhouse-metrics-sink");

        // 4) 异常检测：同一 IP 连续 3 次 HTTP 500
        DataStream<AlertEvent> alerts = timed
                .keyBy(AccessLog::getClientIp)
                .process(new Continuous500Detector(
                        cfg.getConsecutive500Threshold(),
                        cfg.getMaxGapSeconds(),
                        cfg.getStateTtlMinutes()))
                .name("consecutive-500-detector")
                .uid("consecutive-500-detector");

        alerts.addSink(new AlertSink(cfg)).name("alert-sink").uid("alert-sink");

        env.execute("RealtimeLogMonitorJob");
    }
}
