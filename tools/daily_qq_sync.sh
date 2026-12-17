#!/usr/bin/env bash
# daily_qq_sync.sh — 腾讯快照入库 + 股本三方审计修复
#
# 为什么要单独一个任务, 而不是并入 daily_shares_refresh.sh:
#   daily_shares_refresh.sh 是 TSP 自带脚本, 升级会被覆盖; 而且腾讯这一层是
#   「独立第三方校验」, 逻辑上属于外挂, 不该混进主链路。
#
# 为什么要排在 17:10 / 21:10 之后:
#   shares_history_sync 是「全量拉取 → 有差异才整表替换」。我们的修复写进
#   financials/shares 之后, 只要东财当天有新变动就会整表替换掉。排在它后面跑,
#   保证「覆盖 → 我们再补」的顺序, 收盘后看到的总是校准过的状态。
#
# 链路:
#   0. qq_share_audit.py --apply-drops
#      按 data/financials/shares/_qq_drops.json 清单重删已确认的错误行 + 重算换手率。
#      纯本地, 不发网络; 单独一步是为了「后两步失败也不影响已确认的修复」。
#   1. qq_snapshot_sync.py    腾讯全市场快照 → ext_data/ext_qq_valuation/timeseries
#   2. qq_share_audit.py      腾讯 vs instruments vs 股本表 三方审计
#   3. 修复类型 A(财报期错误覆盖, 有总股本倒退铁证) + 定向重算 turnover_rate
#      新发现的类型 A 会追加进 _qq_drops.json, 以后不再依赖启发式重判
#      类型 B(口径分歧) 只进日志, 不自动改
#
# 幂等: 无异常时只读不写, 可反复跑。
set -uo pipefail

ROOT="/Users/mhy/python/TSP/tick-stock-panel"
PY="$ROOT/backend/.venv/bin/python"
LOG_DIR="$ROOT/data/logs"
LOG="$LOG_DIR/qq_sync.log"

mkdir -p "$LOG_DIR"
log() { printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >> "$LOG"; }

if [[ -f "$LOG" ]] && [[ $(stat -f%z "$LOG" 2>/dev/null || echo 0) -gt 5242880 ]]; then
  mv -f "$LOG" "$LOG.1"
fi

cd "$ROOT" || exit 1

# 只在周一~周五写快照分区。法定节假日会多跑一次, 但快照取的是收盘值,
# 多写一个分区无害; 反过来漏跑会丢一天估值数据, 所以宁松勿紧。
DOW=$(date '+%u')
if [[ "$DOW" -le 5 ]]; then
  TRADING=1
else
  TRADING=0
fi

log "=== 开始 (工作日=$TRADING) ==="

# 若股本同步还在跑, 等它写完再动手。东财慢的时候会超过 10 分钟, 两个脚本虽然都
# 原子替换 part.parquet(不会读坏), 但「我们先删、它后整表覆盖」这轮就白跑了。
waited=0
while pgrep -f "shares_history_sync.py" >/dev/null 2>&1; do
  sleep 20
  waited=$((waited + 20))
  if [[ $waited -ge 900 ]]; then
    log "!! 股本同步超过 15 分钟仍在运行, 不再等待, 直接执行"
    break
  fi
done
[[ $waited -gt 0 ]] && log "等待股本同步结束 ${waited}s"

# 0. 先按错误行清单(_qq_drops.json)重删已知脏记录。纯本地操作, 不发网络。
#    单独一步的意义: 后面两步任何一步失败(腾讯接口挂了/东财返回异常), 已经确认
#    的错误行也已经清掉了, 不会因为「审计没跑完」而让脏数据留一整天。
"$PY" tools/qq_share_audit.py --apply-drops >> "$LOG" 2>&1
rc=$?
[[ $rc -ne 0 ]] && log "!! 错误行清单应用失败 rc=$rc" || log "错误行清单已应用"

if [[ "$TRADING" == "1" ]]; then
  "$PY" tools/qq_snapshot_sync.py >> "$LOG" 2>&1
  rc=$?
  [[ $rc -ne 0 ]] && log "!! 腾讯快照同步失败 rc=$rc" || log "腾讯快照已入库"
else
  log "周末, 跳过快照"
fi

"$PY" tools/qq_share_audit.py --repair >> "$LOG" 2>&1
rc=$?
[[ $rc -ne 0 ]] && log "!! 股本审计失败 rc=$rc" || log "股本审计完成"

log "=== 结束 ==="
