#!/usr/bin/env bash
# 从指定外部 Checkpoint 恢复作业（验证不丢不重）
# 用法：bash scripts/check-checkpoint-recovery.sh /tmp/flink-checkpoints/log-monitor/chk-12
set -euo pipefail
CHECKPOINT=${1:?请指定 Checkpoint 路径}
docker exec flink-jobmanager flink run -s "${CHECKPOINT}" \
  -c com.dsj.logmonitor.job.RealtimeLogMonitorJob /tmp/flink-log-monitor.jar
