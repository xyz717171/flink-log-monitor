@echo off
chcp 65001 >nul
setlocal
title 任务2 - Flink 实时日志监控（本地一键运行）
cd /d "%~dp0"

where python >nul 2>nul
if errorlevel 1 (
  echo [错误] 没有找到 python，请先安装 Python 3 并勾选 "Add python.exe to PATH"。
  pause
  exit /b 1
)

echo [1/1] 正在模拟实时日志流：解析清洗 / 滑动窗口 QPS / 连续 500 告警 / 容错校验...
python "tools\local_verify.py"
if errorlevel 1 (
  echo [错误] 验证脚本执行失败。
  pause
  exit /b 1
)

echo.
echo 运行完成，正在用默认浏览器打开预览大盘 output\grafana_preview.html ...
start "" "%~dp0output\grafana_preview.html"
echo.
echo 大盘已打开。如需重新查看运行结果，按任意键关闭本窗口。
pause >nul
exit /b 0
