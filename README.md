# 任务二：基于 Flink 的实时日志监控与异常检测系统

Maven + Java 8 + Flink 1.17.2 工程，实现 Kafka 乱序日志接入 → 侧输出脏数据分离 → 60s/5s 滑动窗口 QPS 与平均响应时间 → 连续 3 次 HTTP 500 告警 → Redis/ClickHouse 落地 → Grafana 大盘，并配置 RocksDB + EXACTLY_ONCE Checkpoint 容错。

## 目录结构

| 路径 | 说明 |
| --- | --- |
| `pom.xml` | Maven 依赖与 shade 打包配置（Flink 1.17.2 / Kafka / CEP / Jedis / ClickHouse JDBC / JUnit） |
| `src/main/java/.../generator/` | Java 日志生成器（乱序、脏数据、500 突发） |
| `src/main/java/.../function/` | 解析+侧输出、窗口增量聚合、连续 500 检测（ValueState+TTL） |
| `src/main/java/.../job/` | 主作业 `RealtimeLogMonitorJob`、CEP 备选作业 `CepAnomalyJob` |
| `src/main/java/.../sink/` | 事务 KafkaSink、RedisSink、ClickHouseSink、AlertSink |
| `src/main/java/.../utils/` | JSON 校验、Watermark 策略、Checkpoint/RocksDB 配置 |
| `src/test/java/` | 解析、窗口聚合、连续 500 检测 JUnit 单元测试 |
| `src/main/resources/` | `application.properties`、`flink-conf.yaml`、`log4j2.properties` |
| `docker-compose.yml` | Kafka + Flink + Redis + ClickHouse + Grafana 一键编排 |
| `clickhouse/init.sql` | ClickHouse 结果表与告警表 |
| `grafana/` | Grafana 大盘 JSON 与 ClickHouse 数据源配置 |
| `scripts/` | 部署、TaskManager 宕机模拟、Checkpoint 恢复脚本 |
| `docs/` | 系统架构设计、容错与状态管理测试方案 |
| `report/` | 结课报告：`结课报告.docx`（最终版，含运行截图与图表）、`结课报告.md`/`.html`（文字稿）、`screenshots/`（终端与大盘截图） |
| `tools/local_verify.py` | 本地无集群逻辑验证与预览大盘生成器 |
| `output/` | 本地验证产出的指标、告警、报表与预览 HTML |

## 快速开始

> **Windows 一键运行**：双击项目根目录的 `启动-任务2-Flink监控.bat`，会自动跑完本地验证并用浏览器打开预览大盘（需已安装 Python 3）。大盘使用本地 `tools/echarts.min.js`，断网也能正常显示图表。

### 1. 本地零集群逻辑验证

```bash
cd D:/dsj/任务2
python tools/local_verify.py
# 打开 output/grafana_preview.html 查看 QPS / 响应时间 / 错误率与告警
```

验证内容除清洗守恒、窗口精确性、189 次突发告警外，还包含 **Checkpoint 容错仿真**：每 800 条做一次快照，
在 5,756 条处模拟进程崩溃（丢弃内存状态与未提交告警），从最近快照恢复后重放剩余数据，
最终 13 个窗口指标与 189 条告警与无故障基线完全一致（不丢不重）。

### 2. Docker Compose 端到端运行

```bash
bash scripts/deploy.sh
# 脚本会依次：compose 拉起基础设施 → 建 Topic → Maven 打包 → 提交 Flink 作业
#             → 后台启动日志生成器（PID 记录在 logs/producer.pid，日志 logs/producer.log）
```

- Flink WebUI：`http://localhost:8081`
- Grafana：`http://localhost:3000`（admin/admin），大盘「Flink 实时日志监控与异常检测大盘」通过 provisioning 自动加载（数据源 ClickHouse-Monitor 亦自动配置）

### 3. 容错测试

```bash
bash scripts/simulate-taskmanager-failure.sh
bash scripts/check-checkpoint-recovery.sh /tmp/flink-checkpoints/log-monitor/chk-12
```

### 4. 单元测试

```bash
mvn test
```

## 关键参数（application.properties）

- `watermark.max.out.of.order.seconds = 5`，`window.allowed.lateness.seconds = 10`
- `window.size.seconds = 60`，`window.slide.seconds = 5`
- `alert.consecutive.500.threshold = 3`，`alert.state.ttl.minutes = 10`
- `checkpoint.interval.ms = 10000`，`state.backend = rocksdb`（增量 Checkpoint，EXACTLY_ONCE）

环境变量可按 `MONITOR_<KEY>` 覆盖配置，例如容器内 `MONITOR_KAFKA_BOOTSTRAP_SERVERS=kafka:9094`。
