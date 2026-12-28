package com.dsj.logmonitor.generator;

import com.dsj.logmonitor.config.MonitorConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.Random;

/**
 * 模拟服务器访问日志生成器，持续写入 Kafka Topic。
 *
 * 数据特征：
 *  1) 事件时间随机回退 0~6 秒，制造时间乱序（用于验证 Watermark 与乱序容错）；
 *  2) 按 dirty.ratio 注入格式错误、缺字段、非法状态码、负响应时间等脏数据；
 *  3) 按 burst.probability 注入连续 3~5 次 HTTP 500 的故障突发，触发告警规则；
 *  4) 以 client_ip 作为消息 key，保证同一 IP 落入同一 Kafka 分区，维持分区内相对顺序。
 *
 * 用法：
 *   java -cp target/flink-log-monitor-1.0.0-jar-with-dependencies.jar \
 *        com.dsj.logmonitor.generator.AccessLogProducer [ratePerSecond] [durationSeconds]
 */
public class AccessLogProducer {

    private static final String[] PATHS = {
            "/api/order/create", "/api/user/login", "/api/product/detail",
            "/api/cart/add", "/api/payment/pay", "/api/search", "/health"
    };
    private static final String[] METHODS = {"GET", "POST", "PUT", "DELETE"};

    private final MonitorConfig cfg;
    private final Random random = new Random(20261228L);

    public AccessLogProducer(MonitorConfig cfg) {
        this.cfg = cfg;
    }

    private Properties producerProps() {
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.getKafkaBootstrapServers());
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.ACKS_CONFIG, "all");
        p.put(ProducerConfig.RETRIES_CONFIG, 3);
        p.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
        p.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
        p.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        return p;
    }

    private String randomIp() {
        return "10." + random.nextInt(20) + "." + random.nextInt(255) + "." + (1 + random.nextInt(254));
    }

    /** 生成一条正常或非法 JSON 日志。 */
    private String generateLine(long eventTime, String ip, String path, boolean force500) {
        if (force500) {
            return "{\"event_time\":" + eventTime + ",\"client_ip\":\"" + ip
                    + "\",\"request_path\":\"" + path + "\",\"http_method\":\"POST\","
                    + "\"status_code\":500,\"response_time_ms\":" + (1200 + random.nextInt(2800))
                    + ",\"trace_id\":\"trace-" + random.nextInt(999999) + "\",\"user_id\":\"U1001\"}";
        }
        if (random.nextDouble() < cfg.getProducerDirtyRatio()) {
            // 6 类脏数据混合注入
            switch (random.nextInt(6)) {
                case 0:
                    return "{\"event_time\":" + eventTime + ",\"client_ip\":\"" + ip + "\", BROKEN_JSON";
                case 1:
                    return "{\"event_time\":" + eventTime + ",\"request_path\":\"/api/order/create\","
                            + "\"status_code\":200,\"response_time_ms\":120}"; // 缺失 client_ip
                case 2:
                    return "{\"event_time\":" + eventTime + ",\"client_ip\":\"" + ip
                            + "\",\"request_path\":\"/api/order/create\",\"status_code\":999,"
                            + "\"response_time_ms\":120}";
                case 3:
                    return "{\"event_time\":" + eventTime + ",\"client_ip\":\"" + ip
                            + "\",\"request_path\":\"/api/order/create\",\"status_code\":200,"
                            + "\"response_time_ms\":-50}";
                case 4:
                    return "{\"event_time\":\"not-a-timestamp\",\"client_ip\":\"" + ip
                            + "\",\"request_path\":\"/api/order/create\",\"status_code\":200,"
                            + "\"response_time_ms\":80}";
                default:
                    return "not-json-at-all";
            }
        }

        int status;
        double r = random.nextDouble();
        if (r < 0.90) status = 200;
        else if (r < 0.95) status = 404;
        else if (r < 0.985) status = 502;
        else status = 500;
        long rt = status == 200 ? (20 + random.nextInt(450)) : (600 + random.nextInt(2400));
        return "{\"event_time\":" + eventTime
                + ",\"client_ip\":\"" + ip + "\""
                + ",\"request_path\":\"" + path + "\""
                + ",\"http_method\":\"" + METHODS[random.nextInt(METHODS.length)] + "\""
                + ",\"status_code\":" + status
                + ",\"response_time_ms\":" + rt
                + ",\"trace_id\":\"trace-" + random.nextInt(999999) + "\""
                + ",\"user_id\":\"U" + (1000 + random.nextInt(9000)) + "\"}";
    }

    public void run(int ratePerSecond, int durationSeconds) throws Exception {
        KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps());
        long endNanos = durationSeconds > 0
                ? System.nanoTime() + durationSeconds * 1_000_000_000L : Long.MAX_VALUE;
        long seq = 0;
        try {
            while (System.nanoTime() < endNanos) {
                long batchStart = System.nanoTime();
                for (int i = 0; i < ratePerSecond; i++) {
                    String ip = randomIp();
                    String path = PATHS[random.nextInt(PATHS.length)];
                    // 事件时间回退 0~6000ms，制造最多 6s 乱序；
                    // 0.2% 极端迟到事件用于验证超过 Watermark + allowedLateness 的迟到侧输出
                    long eventTime = System.currentTimeMillis() - random.nextInt(6000);
                    if (random.nextDouble() < 0.002) {
                        eventTime = System.currentTimeMillis() - (16000 + random.nextInt(6000));
                    }

                    if (random.nextDouble() < cfg.getProducerBurstProbability()) {
                        // 故障突发：同一 IP 连续 3~5 次 500
                        int burst = 3 + random.nextInt(3);
                        for (int b = 0; b < burst; b++) {
                            String line = generateLine(eventTime + b * 100L, ip, "/api/order/create", true);
                            producer.send(new ProducerRecord<>(cfg.getInputTopic(), ip, line));
                            seq++;
                        }
                    } else {
                        String line = generateLine(eventTime, ip, path, false);
                        producer.send(new ProducerRecord<>(cfg.getInputTopic(), ip, line));
                        seq++;
                    }
                }
                if (seq % (ratePerSecond * 10L) == 0) {
                    System.out.println("produced=" + seq + " topic=" + cfg.getInputTopic());
                }
                long elapsedMs = (System.nanoTime() - batchStart) / 1_000_000L;
                if (elapsedMs < 1000L) {
                    Thread.sleep(1000L - elapsedMs);
                }
            }
        } finally {
            producer.flush();
            producer.close();
        }
        System.out.println("DONE produced=" + seq);
    }

    public static void main(String[] args) throws Exception {
        MonitorConfig cfg = new MonitorConfig();
        int rate = args.length > 0 ? Integer.parseInt(args[0]) : cfg.getProducerRate();
        int duration = args.length > 1 ? Integer.parseInt(args[1]) : cfg.getProducerDurationSeconds();
        System.out.println("Starting AccessLogProducer: rate=" + rate + "/s, duration=" + duration
                + "s, bootstrap=" + cfg.getKafkaBootstrapServers() + ", topic=" + cfg.getInputTopic());
        new AccessLogProducer(cfg).run(rate, duration);
    }
}
