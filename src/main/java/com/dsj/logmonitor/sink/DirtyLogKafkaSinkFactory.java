package com.dsj.logmonitor.sink;

import com.dsj.logmonitor.config.MonitorConfig;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;

/**
 * 脏数据 / 迟到数据回写 Kafka 的 Sink 工厂。
 * 使用事务型 KafkaSink（EXACTLY_ONCE），与 Flink Checkpoint 协同保证端到端精确一次。
 */
public final class DirtyLogKafkaSinkFactory {

    private DirtyLogKafkaSinkFactory() {
    }

    public static KafkaSink<String> create(MonitorConfig cfg, String topic, String txPrefix) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(cfg.getKafkaBootstrapServers())
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliverGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(txPrefix)
                .build();
    }
}
