#!/usr/bin/env bash
# daily_shares_refresh.sh — 每日股本同步 + 换手率增量重算
#
# 为什么需要定时:
#   `data/financials/shares/part.parquet` 来自东方财富 F10, **不在扶摇的日更管道里**。
#   不主动同步的话, 送转/定增/解禁/债转股这些新的股本变动永远进不来,
#   当天的 turnover_rate 会一直用旧股本 —— 这正是 2026-11 大修之前的状态。
#
# 链路:
#   1. shares_history_sync.py   抓东财 → 与旧快照 diff → 有差异才写盘
#   2. turnover_refresh.py      只重算 date >= 最早变动日 的 turnover_rate 一列
#      (不动复权价、不动递推指标 —— 换手率与因子无关, 没必要重算整表)
#   3. refresh-cache            让后端丢掉 300 天 enriched 缓存, 接口立刻生效
#
# 幂等: 无股本变化时只发一次 HTTP 请求(约 20s), 不写盘、不重算, 可安全反复跑。
#
# 用法:
#   ./tools/daily_shares_refresh.sh            # 正式运行
#   ./tools/daily_shares_refresh.sh --dry-run  # 只抓取和报告, 不写盘
set -uo pipefail

ROOT="/Users/mhy/python/TSP/tick-stock-panel"
PY="$ROOT/backend/.venv/bin/python"
LOG_DIR="$ROOT/data/logs"
LOG="$LOG_DIR/shares_refresh.log"
STATE="$ROOT/data/_shares_sync_state.json"
API="http://127.0.0.1:3018"

DRY=0
[[ "${1:-}" == "--dry-run" ]] && DRY=1

mkdir -p "$LOG_DIR"
log() { printf '%s %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*" >> "$LOG"; }

# 日志超过 5MB 就滚动一次, 避免无界增长
if [[ -f "$LOG" ]] && [[ $(stat -f%z "$LOG" 2>/dev/null || echo 0) -gt 5242880 ]]; then
  mv -f "$LOG" "$LOG.1"
fi

log "=== 开始 股本同步 $( [[ $DRY == 1 ]] && echo '(dry-run)' ) ==="
cd "$ROOT" || exit 1

# 1. 抓取 + diff
if [[ $DRY == 1 ]]; then
  "$PY" tools/shares_history_sync.py --diff-only >> "$LOG" 2>&1
else
  "$PY" tools/shares_history_sync.py >> "$LOG" 2>&1
fi
rc=$?
if [[ $rc -ne 0 ]]; then
  log "!! 股本同步失败 rc=$rc, 后续步骤跳过"
  exit $rc
fi

# 2. 判断是否有待重算的差异
NEED=$("$PY" -c "
import json
try:
    st = json.load(open('$STATE'))
except Exception:
    print(0); raise SystemExit
syms = st.get('changed_symbols') or []
print(len(syms) if not st.get('consumed', False) else 0)
" 2>/dev/null || echo 0)

if [[ "${NEED:-0}" -gt 0 ]]; then
  log "有 $NEED 只标的待重算换手率"
  if [[ $DRY == 1 ]]; then
    "$PY" tools/turnover_refresh.py --dry-run >> "$LOG" 2>&1
  else
    "$PY" tools/turnover_refresh.py >> "$LOG" 2>&1
    trc=$?
    if [[ $trc -ne 0 ]]; then
      log "!! 换手率重算失败 rc=$trc"
    fi
  fi
else
  log "无股本变化, 跳过历史重算"
fi

# 3. 当天分区统一按股本表重算
#    盘中的行情是后端实时写进去的, 那时东财当天的股本变动还没出;
#    收盘后(本任务 17:10 / 21:10)东财已更新, 这里把当天 1 个分区刷一遍。
#    成本 ~3s, 非交易日直接命中 0 行退出。
TODAY=$("$PY" -c "import sys; sys.path.insert(0,'$ROOT/backend'); from app.market_time import cn_today; print(cn_today())" 2>/dev/null || echo "")
if [[ -n "$TODAY" ]]; then
  if [[ $DRY == 1 ]]; then
    "$PY" tools/turnover_refresh.py --all --since "$TODAY" --dry-run >> "$LOG" 2>&1
  else
    "$PY" tools/turnover_refresh.py --all --since "$TODAY" >> "$LOG" 2>&1
    droc=$?
    [[ $droc -ne 0 ]] && log "!! 当天换手率刷新失败 rc=$droc" || log "当天($TODAY)换手率已按股本表刷新"
  fi
fi

# 4. 刷新后端缓存(失败不影响数据, 只影响接口即时可见性)
if [[ $DRY == 0 ]]; then
  code=$(curl -s -m 60 -o /dev/null -w '%{http_code}' -X POST "$API/api/data/refresh-cache" \
         -H 'Content-Type: application/json' -d '{}' 2>/dev/null || echo "-")
  log "refresh-cache → HTTP $code"
fi

log "=== 结束 ==="
