#!/usr/bin/env bash
# 容错测试：模拟 TaskManager 宕机并观察 Flink 自动重启与 Checkpoint 恢复
set -euo pipefail

echo "=== [1/4] 记录故障前 Checkpoint 列表 ==="
CHECKPOINT_DIR=${1:-/tmp/flink-checkpoints/log-monitor}
docker exec flink-taskmanager ls -lt "${CHECKPOINT_DIR}" | head -10 || true

echo "=== [2/4] 记录 Kafka 消费位点与 ClickHouse 当前行数 ==="
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group flink-log-monitor || true
docker exec clickhouse clickhouse-client --query "SELECT count() FROM monitor.window_metrics" || true

echo "=== [3/4] 强制杀死一个 TaskManager 容器（Flink 将触发故障恢复） ==="
TM=$(docker ps --format '{{.Names}}' | grep 'flink-taskmanager' | head -1)
echo "killing ${TM}"
docker kill "${TM}"
# docker compose 会自动拉起新的 TaskManager 并加入集群
sleep 20

echo "=== [4/4] 检查恢复后的作业状态与指标连续性 ==="
curl -s http://localhost:8081/jobs | python -c "import sys,json; d=json.load(sys.stdin); print([(j['id'],j['status']) for j in d.get('jobs',[])])" || true
docker exec clickhouse clickhouse-client --query \
  "SELECT count(), max(window_end) FROM monitor.window_metrics" || true
echo "说明：若 QPS 折线无断崖/重复尖峰、ClickHouse 窗口数单调增长，则验证成功。"
