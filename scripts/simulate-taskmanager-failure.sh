#!/usr/bin/env bash
# ============================================================================
# 容错测试：模拟 TaskManager 宕机并观察 Flink 自动恢复与 Checkpoint 续算
# 用法：bash scripts/simulate-taskmanager-failure.sh [/tmp/flink-checkpoints/log-monitor]
# 说明：
#   - 两个 TaskManager 副本中随机杀掉一个（docker kill），未提交状态与未完成 Checkpoint 丢失；
#   - JobManager 将该 TaskManager 上的 Task 重新调度到存活节点/重启后的容器，
#     并从最近一次已完成的 Checkpoint 恢复状态与 Kafka 消费位点；
#   - 切到 simulate 前建议另开终端 tail Redis/ClickHouse 或观察 Grafana 折线。
# ============================================================================
set -euo pipefail
CHECKPOINT_DIR=${1:-/tmp/flink-checkpoints/log-monitor}

echo "=== [1/5] 定位一个运行中的 TaskManager 容器 ==="
TM=$(docker ps --format '{{.Names}}' | grep 'taskmanager' | head -1 || true)
if [ -z "${TM}" ]; then
  echo "未找到运行中的 TaskManager 容器，请先执行 bash scripts/deploy.sh" >&2
  exit 1
fi
echo "目标容器：${TM}"

echo "=== [2/5] 记录故障前 Checkpoint 列表 ==="
docker exec flink-jobmanager ls -lt "${CHECKPOINT_DIR}" 2>/dev/null | head -10 || true

echo "=== [3/5] 记录 Kafka 消费位点与 ClickHouse 当前行数 ==="
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group flink-log-monitor || true
docker exec clickhouse clickhouse-client --query \
  "SELECT count(), max(window_end) FROM monitor.window_metrics" || true

echo "=== [4/5] 强制杀死 ${TM}（模拟 TaskManager 宕机） ==="
docker kill "${TM}"
# taskmanager 配置了 restart: unless-stopped，被杀容器会被 Docker 自动拉起并重新注册到 JobManager
sleep 20

echo "=== [5/5] 检查恢复后的作业状态与指标连续性 ==="
curl -s http://localhost:8081/jobs | python -c \
  "import sys,json; d=json.load(sys.stdin); print([(j['id'],j['status']) for j in d.get('jobs',[])])" || true
docker exec clickhouse clickhouse-client --query \
  "SELECT count(), max(window_end) FROM monitor.window_metrics" || true
echo "验收标准：作业恢复 RUNNING；QPS 折线无断崖/重复尖峰；ClickHouse 窗口数单调增长；同一故障波次不重复告警。"
