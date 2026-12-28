package com.dsj.logmonitor.utils;

import com.dsj.logmonitor.config.MonitorConfig;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * 精确一次（EXACTLY_ONCE）Checkpoint 与 RocksDB 状态后端配置。
 *
 * 选择 RocksDB 的理由：
 *  - 告警检测状态（每个 IP 的连续 500 计数与时间戳）随 IP 规模增长，可超出 JVM 堆内存；
 *  - RocksDB 支持增量 Checkpoint，降低高频（10s 一次）Checkpoint 的 I/O 开销；
 *  - 状态落盘，TaskManager 宕机后可从最近已完成 Checkpoint 恢复。
 */
public final class CheckpointConfigurer {

    private CheckpointConfigurer() {
    }

    public static void configure(StreamExecutionEnvironment env, MonitorConfig cfg) {
        env.enableCheckpointing(cfg.getCheckpointIntervalMs(), CheckpointingMode.EXACTLY_ONCE);
        CheckpointConfig cc = env.getCheckpointConfig();
        cc.setMinPauseBetweenCheckpoints(cfg.getCheckpointMinPauseMs());
        cc.setCheckpointTimeout(cfg.getCheckpointTimeoutMs());
        cc.setMaxConcurrentCheckpoints(1);
        cc.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        cc.setTolerableCheckpointFailureNumber(2);
        // 开启非对齐 Checkpoint，在反压场景下避免 Checkpoint barrier 长时间阻塞
        cc.enableUnalignedCheckpoints();

        env.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        env.getCheckpointConfig().setCheckpointStorage(
                new FileSystemCheckpointStorage(cfg.getCheckpointDir()));
    }
}
