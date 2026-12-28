#!/usr/bin/env bash
# 端到端部署脚本：启动容器 -> 创建 Topic -> Maven 打包 -> 提交 Flink 作业 -> 启动日志生成器
set -euo pipefail
BASE_DIR=$(cd "$(dirname "$0")/.." && pwd)
JAR=${BASE_DIR}/target/flink-log-monitor-1.0.0-jar-with-dependencies.jar

echo "[1/5] 启动 Docker 基础设施"
docker compose -f "${BASE_DIR}/docker-compose.yml" up -d

echo "[2/5] 创建 Kafka Topics"
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic server-access-log --partitions 4 --replication-factor 1
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic server-access-log-dirty --partitions 4 --replication-factor 1
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic server-access-log-late --partitions 4 --replication-factor 1
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic server-access-alert --partitions 4 --replication-factor 1

echo "[3/5] 编译打包（含 shade 依赖）"
cd "${BASE_DIR}" && mvn -q clean package -DskipTests

echo "[4/5] 提交 Flink 作业（EXACTLY_ONCE + RocksDB Checkpoint）"
docker cp "${JAR}" flink-jobmanager:/tmp/flink-log-monitor.jar
docker exec flink-jobmanager flink run -d \
  -c com.dsj.logmonitor.job.RealtimeLogMonitorJob \
  /tmp/flink-log-monitor.jar

echo "[5/5] 启动日志生成器（800 条/秒，持续运行）"
echo "  可另开终端执行：java -cp '${JAR}' com.dsj.logmonitor.generator.AccessLogProducer 800 0"
echo "  Grafana: http://localhost:3000 (admin/admin)"
echo "  Flink UI: http://localhost:8081"
