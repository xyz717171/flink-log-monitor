#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Flink 实时日志监控逻辑的本地验证器（任务二）

在无 Kafka/Flink 集群环境下，严格复刻主作业的核心逻辑：
  - 严格 JSON 解析 + 侧输出脏数据分离
  - 事件时间 + 有界乱序 Watermark（5s）+ allowedLateness（10s）+ 迟到侧输出
  - 60s 长度 / 5s 步长滑动窗口的 QPS 与平均响应时间增量聚合
  - 同一 IP 连续 3 次 HTTP 500 检测（含状态重置、告警去重、乱序忽略）

产出：
  - sample-data/access_logs_sample.jsonl  模拟访问日志样本
  - output/metrics_preview.json           窗口指标序列
  - output/alerts_preview.json            告警事件
  - output/dirty_logs.jsonl               侧输出脏数据样本
  - output/verify_report.json             守恒与精确性校验结果
  - output/grafana_preview.html           本地 Grafana 风格预览大盘

用法：python tools/local_verify.py
"""

import json
import math
import os
import random
from collections import defaultdict
from datetime import datetime, timedelta, timezone

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(BASE, "output")
SAMPLE = os.path.join(BASE, "sample-data")
CST = timezone(timedelta(hours=8))

WINDOW_SIZE_MS = 60000
WINDOW_SLIDE_MS = 5000
MAX_OUT_OF_ORDER_MS = 5000
ALLOWED_LATENESS_MS = 10000
THRESHOLD_500 = 3
SAME_IP_MAX_GAP_MS = 60000
DIRTY_RATIO = 0.03
BURST_PROBABILITY = 0.02
RATE_PER_SEC = 150
DURATION_SEC = 60
SEED = 20261228

PATHS = ["/api/order/create", "/api/user/login", "/api/product/detail",
         "/api/cart/add", "/api/payment/pay", "/api/search", "/health"]


def parse_access_log(line):
    """与 JsonUtil.parseAccessLog 等价的严格校验，返回 (log, dirty_reason)。"""
    if not line or not line.strip():
        return None, "empty_line"
    try:
        r = json.loads(line)
    except json.JSONDecodeError:
        return None, "malformed_json"
    if not isinstance(r, dict):
        return None, "not_json_object"
    ts = r.get("event_time")
    ip = r.get("client_ip", "")
    path = r.get("request_path", "")
    code = r.get("status_code")
    rt = r.get("response_time_ms")
    if not isinstance(ts, int) or ts <= 1577836800000:
        return None, "invalid_event_time"
    if not isinstance(ip, str) or not all(
            p.isdigit() and 0 <= int(p) <= 255 for p in ip.split(".")) or len(ip.split(".")) != 4:
        return None, "invalid_ip"
    if not isinstance(path, str) or not path.startswith("/"):
        return None, "invalid_path"
    if not isinstance(code, int) or not (100 <= code <= 599):
        return None, "invalid_status_code"
    if not isinstance(rt, int) or not (0 <= rt <= 600000):
        return None, "invalid_response_time"
    return r, None


def generate_logs(rng, base_ts):
    """生成具备乱序/脏数据/500突发的访问日志，返回 (lines, expected_500_bursts)。"""
    lines = []
    bursts = 0
    for sec in range(DURATION_SEC):
        for i in range(RATE_PER_SEC):
            arrival_ts = base_ts + sec * 1000 + int(i * 1000 / RATE_PER_SEC)
            # 事件时间随机回退 0~6000ms，制造最多 6s 乱序；
            # 另有 0.2% 极端迟到事件，用于验证超过 Watermark+allowedLateness 的迟到侧输出
            event_ts = arrival_ts - rng.randint(0, 6000)
            if rng.random() < 0.002:
                event_ts = arrival_ts - rng.randint(16000, 22000)
            ip = f"10.{rng.randint(0, 19)}.{rng.randint(0, 254)}.{rng.randint(1, 254)}"
            path = rng.choice(PATHS)

            if rng.random() < BURST_PROBABILITY:
                bursts += 1
                for b in range(3 + rng.randint(0, 2)):
                    lines.append(json.dumps({
                        "event_time": event_ts + b * 100,
                        "client_ip": ip,
                        "request_path": "/api/order/create",
                        "http_method": "POST",
                        "status_code": 500,
                        "response_time_ms": 1200 + rng.randint(0, 2800),
                        "trace_id": f"trace-burst-{bursts}-{b}",
                        "user_id": "U1001",
                    }))
                continue

            if rng.random() < DIRTY_RATIO:
                lines.append(make_dirty(rng, event_ts, ip))
                continue

            r = rng.random()
            status = 200 if r < 0.90 else (404 if r < 0.95 else (502 if r < 0.985 else 500))
            rt = 20 + rng.randint(0, 430) if status == 200 else 600 + rng.randint(0, 2400)
            lines.append(json.dumps({
                "event_time": event_ts,
                "client_ip": ip,
                "request_path": path,
                "http_method": rng.choice(["GET", "POST", "PUT"]),
                "status_code": status,
                "response_time_ms": rt,
                "trace_id": f"trace-{len(lines)}",
                "user_id": f"U{1000 + rng.randint(0, 8999)}",
            }))
    return lines, bursts


def make_dirty(rng, ts, ip):
    kind = rng.randint(0, 5)
    if kind == 0:
        return '{"event_time":%d,"client_ip":"%s", BROKEN_JSON' % (ts, ip)
    if kind == 1:
        return json.dumps({"event_time": ts, "request_path": "/api/x", "status_code": 200, "response_time_ms": 10})
    if kind == 2:
        return json.dumps({"event_time": ts, "client_ip": ip, "request_path": "/api/x",
                           "status_code": 999, "response_time_ms": 10})
    if kind == 3:
        return json.dumps({"event_time": ts, "client_ip": ip, "request_path": "/api/x",
                           "status_code": 200, "response_time_ms": -50})
    if kind == 4:
        return json.dumps({"event_time": "bad", "client_ip": ip, "request_path": "/api/x",
                           "status_code": 200, "response_time_ms": 80})
    return "not-json-at-all"


def window_bounds(ts):
    """返回事件时间 ts 所属的所有 60s/5s 滑动窗口 (start, end)。"""
    latest_end = ((ts // WINDOW_SLIDE_MS) + 1) * WINDOW_SLIDE_MS
    first_start = latest_end - WINDOW_SIZE_MS
    return [(s, s + WINDOW_SIZE_MS) for s in range(first_start, latest_end, WINDOW_SLIDE_MS)]


def simulate_flink(lines):
    """模拟解析分流、Watermark 推进、滑动窗口聚合、连续 500 检测。"""
    dirty = []
    clean = []
    dirty_reasons = defaultdict(int)
    for line in lines:
        log, reason = parse_access_log(line)
        if reason:
            dirty.append(line)
            dirty_reasons[reason] += 1
        else:
            clean.append(log)

    # 按到达顺序处理（与 Kafka 分区内顺序一致），增量累加器 + 独立参考集合双路计算
    max_ts = 0
    windows = {}            # 增量聚合累加器（对应 WindowMetricsAggregate）
    accepted_events = defaultdict(list)  # 暴力重算参考集合
    late_dropped = 0
    late_allowed = 0
    for log in clean:
        ts = log["event_time"]
        max_ts = max(max_ts, ts)
        watermark = max_ts - MAX_OUT_OF_ORDER_MS
        for b in window_bounds(ts):
            w_end = b[1]
            if watermark >= w_end - 1 + ALLOWED_LATENESS_MS:
                late_dropped += 1
                continue
            if watermark >= w_end - 1:
                late_allowed += 1
            w = windows.setdefault(b, {"count": 0, "sum_rt": 0, "error": 0,
                                       "max_rt": 0, "min_rt": 10**9})
            w["count"] += 1
            w["sum_rt"] += log["response_time_ms"]
            w["max_rt"] = max(w["max_rt"], log["response_time_ms"])
            w["min_rt"] = min(w["min_rt"], log["response_time_ms"])
            if log["status_code"] >= 500:
                w["error"] += 1
            accepted_events[b].append(log)

    # 仅输出已触发（Watermark 越过窗口结束）的窗口
    final_watermark = max_ts - MAX_OUT_OF_ORDER_MS
    metrics = []
    for (start, end), w in sorted(windows.items()):
        if final_watermark < end - 1:
            continue  # 尚未触发的尾部窗口
        if w["count"] == 0:
            continue
        metrics.append({
            "window_start": start,
            "window_end": end,
            "qps": round(w["count"] / (WINDOW_SIZE_MS / 1000.0), 3),
            "avg_response_time_ms": round(w["sum_rt"] / w["count"], 3),
            "max_response_time_ms": w["max_rt"],
            "min_response_time_ms": w["min_rt"],
            "request_count": w["count"],
            "error_count": w["error"],
            "error_rate": round(w["error"] / w["count"], 5),
        })

    # 连续 N 次 HTTP 500 检测（按 IP 状态机）
    state = {}
    alerts = []
    for log in clean:
        ip = log["client_ip"]
        ts = log["event_time"]
        st = state.setdefault(ip, {"count": 0, "last_ts": 0, "first_err": None, "alerted": False})
        if ts < st["last_ts"]:
            continue  # 乱序旧事件忽略
        st["last_ts"] = ts
        if log["status_code"] != 500:
            st["count"] = 0
            st["first_err"] = None
            st["alerted"] = False
            continue
        if st["first_err"] is not None and ts - st["first_err"] > SAME_IP_MAX_GAP_MS:
            st["count"] = 0
            st["first_err"] = None
            st["alerted"] = False
        if st["count"] == 0:
            st["first_err"] = ts
        st["count"] += 1
        if st["count"] >= THRESHOLD_500 and not st["alerted"]:
            alerts.append({
                "alert_time": ts,
                "client_ip": ip,
                "consecutive_500_count": st["count"],
                "first_error_time": st["first_err"],
                "last_error_time": ts,
                "request_path": log["request_path"],
                "rule": f"CONSECUTIVE_{THRESHOLD_500}_HTTP_500",
                "message": f"IP {ip} 连续 {st['count']} 次返回 HTTP 500，路径 {log['request_path']}",
            })
            st["alerted"] = True

    # 精确性校验：增量聚合结果 vs 基于相同受理集合的暴力重算（验证增量函数正确性）
    exact = True
    for m in metrics:
        b = (m["window_start"], m["window_end"])
        evs = accepted_events[b]
        cnt = len(evs)
        sum_rt = sum(e["response_time_ms"] for e in evs)
        err = sum(1 for e in evs if e["status_code"] >= 500)
        if not (m["request_count"] == cnt and m["error_count"] == err
                and abs(m["avg_response_time_ms"] - sum_rt / cnt) < 0.001
                and m["max_response_time_ms"] == max(e["response_time_ms"] for e in evs)):
            exact = False
            break

    return {
        "dirty": dirty,
        "dirty_reasons": dict(dirty_reasons),
        "clean_count": len(clean),
        "metrics": metrics,
        "alerts": alerts,
        "late_allowed": late_allowed,
        "late_dropped": late_dropped,
        "exactness_verified": exact,
        "max_ts": max_ts,
    }


def write_preview_html(metrics, alerts):
    html = """<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="UTF-8"><title>Flink 实时日志监控 · 本地预览大盘</title>
<script src="../tools/echarts.min.js"></script>
<style>body{margin:0;background:#0b1220;color:#e2e8f0;font-family:system-ui,"Microsoft YaHei",sans-serif}
header{padding:18px 28px;background:#111c33;border-bottom:1px solid #1e293b}h1{margin:0;font-size:20px}
p.sub{margin:6px 0 0;color:#94a3b8;font-size:12px}.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px;padding:18px}
.card{background:#111c33;border:1px solid #1e293b;border-radius:10px;padding:14px}
.card h2{font-size:14px;margin:0 0 10px;color:#93c5fd}.chart{height:280px;width:100%}
table{width:100%;border-collapse:collapse;font-size:12px}th,td{padding:6px;border-bottom:1px solid #1e293b;text-align:left}
th{color:#94a3b8}</style></head><body>
<header><h1>Flink 实时日志监控与异常检测 · Grafana 风格预览</h1>
<p class="sub">滑动窗口 60s / 步长 5s ｜ Watermark 乱序容忍 5s ｜ 迟到容忍 10s ｜ 连续 3 次 HTTP 500 告警</p></header>
<div class="grid">
<div class="card"><h2>系统 QPS（req/s）</h2><div id="qps" class="chart"></div></div>
<div class="card"><h2>平均 / 最大响应时间（ms）</h2><div id="rt" class="chart"></div></div>
<div class="card"><h2>5xx 错误率（%）</h2><div id="err" class="chart"></div></div>
<div class="card"><h2>连续 500 告警事件（__ALERT_COUNT__ 条）</h2><div style="max-height:280px;overflow:auto"><table>
<tr><th>告警时间</th><th>异常 IP</th><th>连续次数</th><th>请求路径</th></tr>__ALERT_ROWS__</table></div></div>
</div><script>
const M=__METRICS_JSON__;
const t=M.map(m=>new Date(m.window_end).toLocaleTimeString('zh-CN',{hour12:false}));
const base={tooltip:{trigger:'axis'},grid:{left:55,right:20,top:34,bottom:48},xAxis:{type:'category',data:t,axisLabel:{rotate:30,color:'#94a3b8'}},legend:{top:0,textStyle:{color:'#cbd5e1'}}};
if(typeof echarts!=='undefined'){
 echarts.init(document.getElementById('qps')).setOption({...base,yAxis:{type:'value',name:'QPS',nameTextStyle:{color:'#94a3b8'},axisLabel:{color:'#94a3b8'},splitLine:{lineStyle:{color:'#1e293b'}}},
  series:[{name:'QPS',type:'line',smooth:true,data:M.map(m=>m.qps),itemStyle:{color:'#38bdf8'},areaStyle:{opacity:.15}}]});
 echarts.init(document.getElementById('rt')).setOption({...base,yAxis:{type:'value',name:'ms',nameTextStyle:{color:'#94a3b8'},axisLabel:{color:'#94a3b8'},splitLine:{lineStyle:{color:'#1e293b'}}},
  series:[{name:'平均RT',type:'line',smooth:true,data:M.map(m=>m.avg_response_time_ms),itemStyle:{color:'#a78bfa'}},
          {name:'最大RT',type:'line',data:M.map(m=>m.max_response_time_ms),itemStyle:{color:'#f472b6'}}]});
 echarts.init(document.getElementById('err')).setOption({...base,yAxis:{type:'value',name:'%',nameTextStyle:{color:'#94a3b8'},axisLabel:{color:'#94a3b8'},splitLine:{lineStyle:{color:'#1e293b'}}},
  series:[{name:'错误率',type:'line',smooth:true,data:M.map(m=>(m.error_rate*100).toFixed(3)),itemStyle:{color:'#fb7185'},areaStyle:{opacity:.15}}]});
}
</script></body></html>"""
    html = html.replace("__ALERT_COUNT__", str(len(alerts)))
    html = html.replace("__ALERT_ROWS__", "".join(
        "<tr><td>%s</td><td>%s</td><td>%d</td><td>%s</td></tr>" % (
            datetime.fromtimestamp(a["alert_time"] / 1000, tz=CST).strftime("%H:%M:%S"),
            a["client_ip"], a["consecutive_500_count"], a["request_path"])
        for a in alerts[:50]))
    html = html.replace("__METRICS_JSON__", json.dumps(metrics, ensure_ascii=False))
    with open(os.path.join(OUT, "grafana_preview.html"), "w", encoding="utf-8") as f:
        f.write(html)


def main():
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(SAMPLE, exist_ok=True)
    rng = random.Random(SEED)
    base_ts = int(datetime(2026, 12, 28, 10, 0, 0, tzinfo=CST).timestamp() * 1000)
    lines, expected_bursts = generate_logs(rng, base_ts)
    res = simulate_flink(lines)

    with open(os.path.join(SAMPLE, "access_logs_sample.jsonl"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines[:3000]) + "\n")
    with open(os.path.join(OUT, "dirty_logs.jsonl"), "w", encoding="utf-8") as f:
        f.write("\n".join(res["dirty"][:500]) + "\n")
    with open(os.path.join(OUT, "metrics_preview.json"), "w", encoding="utf-8") as f:
        json.dump(res["metrics"], f, ensure_ascii=False, indent=2)
    with open(os.path.join(OUT, "alerts_preview.json"), "w", encoding="utf-8") as f:
        json.dump(res["alerts"], f, ensure_ascii=False, indent=2)
    with open(os.path.join(OUT, "preview_data.js"), "w", encoding="utf-8") as f:
        f.write("window.MONITOR_METRICS = " + json.dumps(res["metrics"], ensure_ascii=False) + ";\n")
        f.write("window.MONITOR_ALERTS = " + json.dumps(res["alerts"], ensure_ascii=False) + ";\n")
    write_preview_html(res["metrics"], res["alerts"])

    report = {
        "total_lines": len(lines),
        "clean_count": res["clean_count"],
        "dirty_count": len(res["dirty"]),
        "dirty_reasons": res["dirty_reasons"],
        "injected_bursts": expected_bursts,
        "triggered_alerts": len(res["alerts"]),
        "sliding_windows": len(res["metrics"]),
        "qps_range": [min(m["qps"] for m in res["metrics"]), max(m["qps"] for m in res["metrics"])],
        "avg_rt_range": [min(m["avg_response_time_ms"] for m in res["metrics"]),
                         max(m["avg_response_time_ms"] for m in res["metrics"])],
        "late_allowed_recomputations": res["late_allowed"],
        "late_dropped_to_side_output": res["late_dropped"],
        "window_aggregation_exactness": res["exactness_verified"],
        "checks": {
            "conservation": res["clean_count"] + len(res["dirty"]) == len(lines),
            "alerts_triggered": len(res["alerts"]) > 0,
            "exactness": res["exactness_verified"],
        },
    }
    with open(os.path.join(OUT, "verify_report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    assert all(report["checks"].values()), "本地验证断言失败"


if __name__ == "__main__":
    main()
