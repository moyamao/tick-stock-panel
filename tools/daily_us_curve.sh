#!/usr/bin/env bash
# daily_us_curve.sh — 美股收盘后采集日内成交量曲线 + 重建中位曲线
#
# 为什么需要定时采集:
#   腾讯 `usMinute/query` 只返回**当日** 391 根累计量, 带 date 参数也被忽略;
#   东财 push2his 本机不通、Yahoo 是地区性 403、Futu/IBKR 未运行 ——
#   历史分钟量在免费源里根本拿不到, 只能每天收盘后存一条, 靠天数累积出基准。
#
# 触发时间为什么是北京时间 05:40 / 06:40 (周二~周六):
#   美股 16:00 ET 收盘 = 夏令时 04:00 / 冬令时 05:00 北京时间(次日),
#   05:40 两季都在收盘之后; 06:40 是对腾讯延迟更新的兜底重跑(幂等覆盖同一分区)。
#   周二~周六 覆盖 周一~周五 的收盘。
#
# 链路:
#   1. us_intraday_curve_sync.py   抓 3 个指数当日分时 → data/us_intraday_curve/date=...
#      非完整交易日(半日市/盘中)返回 rc=2, 不写盘
#   2. rebuild_us_intraday_curve.py 跨日取中位数 → backend/app/services/_us_intraday_curve_data.py
#      样本不足 2 日返回 rc=2, 保留旧曲线不动
set -uo pipefail

ROOT="/Users/mhy/python/TSP/tick-stock-panel"
PY="$ROOT/backend/.venv/bin/python"
LOG_DIR="$ROOT/data/logs"
LOG="$LOG_DIR/us_curve.log"

mkdir -p "$LOG_DIR"
log() { printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >> "$LOG"; }

if [[ -f "$LOG" ]] && [[ $(stat -f%z "$LOG" 2>/dev/null || echo 0) -gt 5242880 ]]; then
  mv -f "$LOG" "$LOG.1"
fi

cd "$ROOT" || exit 1
log "=== 开始 ==="

"$PY" tools/us_intraday_curve_sync.py >> "$LOG" 2>&1
rc=$?
case $rc in
  0) log "当日曲线已入库" ;;
  2) log "非完整交易日(半日市/盘中), 本次未写盘" ;;
  *) log "!! 曲线采集失败 rc=$rc" ;;
esac

# 历史回填: 三条路都不通, 默认不跑, 免得每天浪费 AV 配额 + 刷日志
#   - Yahoo 1m       本机地区性 403 (中文拦页, 整站不可用)
#   - 东财 push2his  本机 RemoteDisconnected (连 push2 报价主机也一样)
#   - Alpha Vantage  免费档的 month= 与 outputsize=full 都是 premium 端点,
#                    compact 只给最近 100 根 1min, 撑不起跨日曲线
# 升级 AV premium 后设 AV_PREMIUM=1 即可让日常脚本自动回填。
DAYS=$(ls -d "$ROOT"/data/us_intraday_curve/date=* 2>/dev/null | wc -l | tr -d ' ')
if [[ "${DAYS:-0}" -lt 10 && "${AV_PREMIUM:-0}" == "1" ]]; then
  log "本地仅 $DAYS 个交易日样本, 用 Alpha Vantage 回填"
  "$PY" tools/us_intraday_curve_sync.py --backfill-av 20 >> "$LOG" 2>&1 \
    && log "AV 回填完成" || log "AV 回填失败(见上方输出)"
fi

"$PY" tools/rebuild_us_intraday_curve.py >> "$LOG" 2>&1
rc=$?
case $rc in
  0) log "中位曲线已重建" ;;
  2) log "样本天数不足, 保留原曲线" ;;
  *) log "!! 曲线重建失败 rc=$rc" ;;
esac

log "=== 结束 ==="
