package com.dsj.logmonitor.job;

import com.dsj.logmonitor.config.MonitorConfig;
import com.dsj.logmonitor.function.LogParseFlatMap;
import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.model.AlertEvent;
import com.dsj.logmonitor.sink.AlertSink;
import com.dsj.logmonitor.utils.CheckpointConfigurer;
import com.dsj.logmonitor.utils.WatermarkFactory;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternSelectFunction;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.SimpleCondition;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.util.List;
import java.util.Map;

/**
 * 备选实现：使用 Flink CEP 检测「同一 IP 连续 3 次 HTTP 500」，与 ProcessFunction 版本等价。
 *
 * 对比：CEP 更适合表达复杂时序模式（如后续扩展「500 后 10s 内再超时」），
 * 但状态开销略高；当前单一规则推荐主作业的 KeyedProcessFunction 实现。
 */
public class CepAnomalyJob {

    public static void main(String[] args) throws Exception {
        MonitorConfig cfg = new MonitorConfig();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        CheckpointConfigurer.configure(env, cfg);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(cfg.getKafkaBootstrapServers())
                .setTopics(cfg.getInputTopic())
                .setGroupId(cfg.getConsumerGroup() + "-cep")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<AccessLog> logs = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .process(new LogParseFlatMap())
                .assignTimestampsAndWatermarks(WatermarkFactory.boundedOutOfOrderness(
                        cfg.getMaxOutOfOrderSeconds(), cfg.getIdlenessSeconds()))
                .keyBy(AccessLog::getClientIp);

        SimpleCondition<AccessLog> is500 = new SimpleCondition<AccessLog>() {
            @Override
            public boolean filter(AccessLog value) {
                return value.getStatusCode() == 500;
            }
        };

        Pattern<AccessLog, ?> pattern = Pattern.<AccessLog>begin("first",
                        org.apache.flink.cep.nfa.aftermatch.AfterMatchSkipStrategy.noSkip())
                .where(is500)
                .next("second").where(is500)
                .next("third").where(is500)
                .within(Time.seconds(30));

        DataStream<AlertEvent> alerts = CEP.pattern(logs, pattern).select(
                new PatternSelectFunction<AccessLog, AlertEvent>() {
                    @Override
                    public AlertEvent select(Map<String, List<AccessLog>> patternMap) {
                        List<AccessLog> first = patternMap.get("first");
                        List<AccessLog> third = patternMap.get("third");
                        AccessLog start = first.get(0);
                        AccessLog end = third.get(0);
                        String rule = "CEP_CONSECUTIVE_3_HTTP_500";
                        String message = "CEP 告警：IP " + start.getClientIp()
                                + " 30 秒内连续 3 次 HTTP 500，路径 " + end.getRequestPath();
                        return new AlertEvent(end.getEventTime(), start.getClientIp(), 3,
                                start.getEventTime(), end.getEventTime(), end.getRequestPath(), rule, message);
                    }
                });

        alerts.addSink(new AlertSink(cfg)).name("alert-sink").uid("cep-alert-sink");
        env.execute("CepAnomalyJob");
    }
}
