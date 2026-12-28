package com.dsj.logmonitor;

import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.utils.JsonUtil;
import org.junit.Test;

import static org.junit.Assert.*;

/** 日志解析与脏数据识别单元测试。 */
public class JsonUtilTest {

    @Test
    public void testValidLog() {
        long now = System.currentTimeMillis();
        String line = "{\"event_time\":" + now + ",\"client_ip\":\"10.1.2.3\","
                + "\"request_path\":\"/api/order/create\",\"http_method\":\"POST\","
                + "\"status_code\":500,\"response_time_ms\":1500,\"trace_id\":\"t1\",\"user_id\":\"U1\"}";
        AccessLog log = JsonUtil.parseAccessLog(line);
        assertNotNull(log);
        assertEquals("10.1.2.3", log.getClientIp());
        assertEquals(500, log.getStatusCode());
        assertEquals(1500L, log.getResponseTimeMs());
        assertEquals(now, log.getEventTime());
    }

    @Test
    public void testDirtyLogs() {
        long now = System.currentTimeMillis();
        assertNull(JsonUtil.parseAccessLog("not-json"));
        assertNull(JsonUtil.parseAccessLog("{\"event_time\":" + now + ",\"client_ip\":\"10.0.0.1\", BROKEN"));
        assertNull(JsonUtil.parseAccessLog("{\"event_time\":" + now + ",\"request_path\":\"/api/x\","
                + "\"status_code\":200,\"response_time_ms\":10}"));              // 缺 IP
        assertNull(JsonUtil.parseAccessLog("{\"event_time\":" + now + ",\"client_ip\":\"10.0.0.1\","
                + "\"request_path\":\"/api/x\",\"status_code\":999,\"response_time_ms\":10}")); // 非法状态码
        assertNull(JsonUtil.parseAccessLog("{\"event_time\":" + now + ",\"client_ip\":\"10.0.0.1\","
                + "\"request_path\":\"/api/x\",\"status_code\":200,\"response_time_ms\":-1}")); // 负响应时间
        assertNull(JsonUtil.parseAccessLog("{\"event_time\":\"bad\",\"client_ip\":\"10.0.0.1\","
                + "\"request_path\":\"/api/x\",\"status_code\":200,\"response_time_ms\":10}")); // 非法时间戳
    }
}
