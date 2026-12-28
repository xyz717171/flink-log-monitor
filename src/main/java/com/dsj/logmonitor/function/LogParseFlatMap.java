package com.dsj.logmonitor.function;

import com.dsj.logmonitor.model.AccessLog;
import com.dsj.logmonitor.utils.JsonUtil;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * 实时 ETL 与清洗：解析 JSON 并按侧输出流（Side Output）分离格式错误/字段非法的脏数据。
 *
 * 主流输出合法 AccessLog；侧输出原始脏行，供写入独立 Kafka Topic 排查。
 * ProcessFunction 继承 AbstractRichFunction，可使用 Context.output(sideOutputTag) API。
 */
public class LogParseFlatMap extends ProcessFunction<String, AccessLog> {

    /** 脏数据侧输出标签，主作业与单元测试必须引用同一个 OutputTag 实例。 */
    public static final OutputTag<String> DIRTY_TAG = new OutputTag<String>("dirty-log") {
    };

    @Override
    public void processElement(String line, Context ctx, Collector<AccessLog> out) throws Exception {
        AccessLog log = JsonUtil.parseAccessLog(line);
        if (log == null) {
            // 解析失败的原始行进入侧输出流，不参与窗口计算与告警检测
            ctx.output(DIRTY_TAG, line);
            return;
        }
        out.collect(log);
    }
}
