#!/usr/bin/env bash
# tsp_service.sh — 把 tick-stock-panel 注册成常驻后台服务(macOS launchd)
#
# 用法:
#   ./tools/tsp_service.sh install      # 安装并立即启动(开机/登录后自动运行)
#   ./tools/tsp_service.sh uninstall    # 卸载(停止并取消自启)
#   ./tools/tsp_service.sh restart      # 重启
#   ./tools/tsp_service.sh stop         # 临时停止(下次登录仍会自动启动)
#   ./tools/tsp_service.sh status       # 查看状态
#   ./tools/tsp_service.sh logs         # 跟踪日志
#   ./tools/tsp_service.sh shares-install  # 只注册「股本同步」定时任务
#
set -uo pipefail

LABEL="com.mhy.tsp.platform"
MINUTE_LABEL="com.mhy.tsp.em_minute_sync"
SHARES_LABEL="com.mhy.tsp.shares_refresh"
ROOT="/Users/mhy/python/TSP/tick-stock-panel"
AGENT_DIR="$HOME/Library/LaunchAgents"
PLIST="$AGENT_DIR/$LABEL.plist"
MINUTE_PLIST="$AGENT_DIR/$MINUTE_LABEL.plist"
SHARES_PLIST="$AGENT_DIR/$SHARES_LABEL.plist"
DOMAIN="gui/$(id -u)"
LOG_DIR="$ROOT/data/logs"

c_ok()   { printf '\033[0;32m%s\033[0m\n' "$*"; }
c_warn() { printf '\033[0;33m%s\033[0m\n' "$*"; }
c_err()  { printf '\033[0;31m%s\033[0m\n' "$*" >&2; }

is_loaded() {
  launchctl print "$DOMAIN/$1" >/dev/null 2>&1
}

do_load() {
  local label="$1" plist="$2"
  if is_loaded "$label"; then
    launchctl bootout "$DOMAIN/$label" >/dev/null 2>&1 || true
    sleep 1
  fi
  # 现代接口; 老系统回退到 load
  if ! launchctl bootstrap "$DOMAIN" "$plist" 2>/dev/null; then
    launchctl load -w "$plist" 2>/dev/null
  fi
  sleep 1
  is_loaded "$label"
}

do_unload() {
  local label="$1" plist="$2"
  launchctl bootout "$DOMAIN/$label" >/dev/null 2>&1 \
    || launchctl unload -w "$plist" >/dev/null 2>&1 || true
  ! is_loaded "$label"
}

cmd_install() {
  if [[ ! -f "$PLIST" ]]; then
    c_err "缺少 $PLIST"
    exit 1
  fi
  mkdir -p "$LOG_DIR"

  # 先注册, 再清端口上的现存实例。
  # 顺序不能反: launchctl 在受限环境(沙箱/无 GUI 会话)会注册失败, 先杀的话
  # 就变成"旧实例已杀、新实例没起来", 服务全停。
  local pids
  pids=$(lsof -nP -tiTCP:3018 -sTCP:LISTEN 2>/dev/null; lsof -nP -tiTCP:3011 -sTCP:LISTEN 2>/dev/null)

  if do_load "$LABEL" "$PLIST"; then
    c_ok "平台服务已注册: $LABEL"
  else
    c_err "注册失败, 现有实例保持不动 (未执行清理)。可在终端直接执行看报错:"
    echo "  launchctl bootstrap $DOMAIN $PLIST"
    exit 1
  fi

  # 注册成功后才清理旧进程, 避免新旧两套叠着跑。
  # launchd 侧是新实例, KeepAlive 会在端口释放后重试拉起。
  if [[ -n "${pids//[[:space:]]/}" ]]; then
    c_warn "清理占用 3018/3011 的旧进程: $(echo $pids | xargs)"
    echo "$pids" | xargs kill 2>/dev/null || true
    sleep 2
    pids=$(lsof -nP -tiTCP:3018 -sTCP:LISTEN 2>/dev/null; lsof -nP -tiTCP:3011 -sTCP:LISTEN 2>/dev/null)
    [[ -n "${pids//[[:space:]]/}" ]] && echo "$pids" | xargs kill -9 2>/dev/null || true
  fi

  # 分钟数据 15:45 抓取(可选, 存在才装)
  if [[ -f "$MINUTE_PLIST" ]]; then
    if do_load "$MINUTE_LABEL" "$MINUTE_PLIST"; then
      c_ok "分钟数据定时任务已注册: $MINUTE_LABEL (周一至五 15:45)"
    else
      c_warn "分钟数据任务注册失败, 不影响平台本体"
    fi
  fi

  # 股本同步 17:10 / 21:10 (可选)
  if [[ -f "$SHARES_PLIST" ]]; then
    if do_load "$SHARES_LABEL" "$SHARES_PLIST"; then
      c_ok "股本同步定时任务已注册: $SHARES_LABEL (周一至五 17:10、21:10)"
    else
      c_warn "股本同步任务注册失败, 可稍后单独执行: $0 shares-install"
    fi
  fi

  echo
  c_warn "等待服务起监听(约 20-40 秒)..."
  local i
  for i in $(seq 1 30); do
    if curl -s -m 2 -o /dev/null "http://127.0.0.1:3011/"; then
      c_ok "前端就绪: http://localhost:3011"
      curl -s -m 2 -o /dev/null "http://127.0.0.1:3018/docs" && c_ok "后端就绪: http://localhost:3018"
      return 0
    fi
    sleep 2
  done
  c_warn "还没起来, 看日志: $0 logs"
}

cmd_uninstall() {
  do_unload "$LABEL" "$PLIST" && c_ok "平台服务已停止并移除自启" || c_warn "平台服务可能本来就没运行"
  if [[ -f "$MINUTE_PLIST" ]]; then
    do_unload "$MINUTE_LABEL" "$MINUTE_PLIST" && c_ok "分钟数据任务已移除"
  fi
  if [[ -f "$SHARES_PLIST" ]]; then
    do_unload "$SHARES_LABEL" "$SHARES_PLIST" && c_ok "股本同步任务已移除"
  fi
  echo
  echo "plist 文件仍保留在 $AGENT_DIR, 想彻底删掉:"
  echo "  rm \"$PLIST\""
}

cmd_shares_install() {
  if [[ ! -f "$SHARES_PLIST" ]]; then
    c_err "缺少 $SHARES_PLIST"
    exit 1
  fi
  if do_load "$SHARES_LABEL" "$SHARES_PLIST"; then
    c_ok "股本同步任务已注册: $SHARES_LABEL"
    echo "  触发时间: 周一至五 17:10、21:10"
    echo "  日志:     $LOG_DIR/shares_refresh.log"
    echo "  手动跑一次: $ROOT/tools/daily_shares_refresh.sh"
  else
    c_err "注册失败。请在「终端」App 里手动执行(本脚本可能运行在受限会话):"
    echo "  launchctl bootstrap $DOMAIN $SHARES_PLIST"
    exit 1
  fi
}

cmd_stop() {
  do_unload "$LABEL" "$PLIST" && c_ok "已停止(下次登录会自动拉起, 要彻底停用请用 uninstall)"
}

cmd_restart() {
  cmd_install
}

cmd_status() {
  printf '%-32s ' "平台服务:"
  if is_loaded "$LABEL"; then c_ok "已注册"; else c_warn "未注册"; fi

  printf '%-32s ' "分钟数据任务:"
  if is_loaded "$MINUTE_LABEL"; then c_ok "已注册"; else c_warn "未注册"; fi

  printf '%-32s ' "股本同步任务:"
  if is_loaded "$SHARES_LABEL"; then c_ok "已注册"; else c_warn "未注册 (可执行 $0 shares-install)"; fi

  echo
  echo "端口:"
  # 同一端口出现两个 pid 不一定是有重复实例 —— uvicorn --reload 的 master 和
  # worker 共享同一个监听 socket, lsof 会列出两条。父子关系标出来免得被误杀。
  _port_line() {
    local port="$1" name="$2" raw
    raw=$(lsof -nP -iTCP:"$port" -sTCP:LISTEN -F pR 2>/dev/null) || true
    if [[ -z "$raw" ]]; then
      printf '  %s %s 无监听\n' "$port" "$name"
      return
    fi
    printf '%s\n' "$raw" | awk -v port="$port" -v name="$name" '
      /^p/ { pid = substr($0, 2); order[++n] = pid; has[pid] = 1 }
      /^R/ { pp[pid] = substr($0, 2) }
      END {
        m = 0
        for (i = 1; i <= n; i++) if (!(pp[order[i]] in has)) master[++m] = order[i]
        if (m == 1 && n > 1)
          printf "  %s %-8s pid=%s (master) + %d 个 worker 子进程共享监听\n", port, name, master[1], n - 1
        else
          for (i = 1; i <= n; i++)
            printf "  %s %-8s pid=%s%s\n", port, name, order[i], ((pp[order[i]] in has) ? " (worker)" : "")
      }'
  }
  _port_line 3018 backend
  _port_line 3011 frontend

  echo
  echo "接口:"
  printf '  前端  %s\n' "$(curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:3011/ 2>/dev/null || echo -)"
  printf '  后端  %s\n' "$(curl -s -m 3 -o /dev/null -w '%{http_code}' http://127.0.0.1:3018/docs 2>/dev/null || echo -)"

  # 三个任务分别打印运行态。只显示一个任务的详情会让人把它的 state
  # 误读成另一个任务的 (尤其日历触发型任务平时就是 not running, 属正常)。
  echo
  echo "launchd 运行态:"
  for pair in "平台服务:$LABEL" "分钟数据:$MINUTE_LABEL" "股本同步:$SHARES_LABEL"; do
    _name="${pair%%:*}"; _lab="${pair#*:}"
    if ! is_loaded "$_lab"; then
      printf '  %-8s 未注册\n' "$_name"
      continue
    fi
    _st=$(launchctl print "$DOMAIN/$_lab" 2>/dev/null | awk -F' = ' '
      $0 ~ "^\tstate = "           { s=$2 }
      $0 ~ "^\tpid = "             { p=$2 }
      $0 ~ "^\truns = "            { r=$2 }
      $0 ~ "^\tlast exit code = "  { e=$2 }
      END {
        printf "state=%s", (s=="" ? "?" : s)
        if (p != "") printf " pid=%s", p
        if (r != "") printf " runs=%s", r
        if (e != "") printf " 上次退出=%s", e
      }')
    printf '  %-8s %s\n' "$_name" "${_st:-state=?}"
  done
}

cmd_logs() {
  mkdir -p "$LOG_DIR"
  c_warn "跟踪 $LOG_DIR/platform.log  (Ctrl-C 退出)"
  tail -f "$LOG_DIR/platform.log" "$LOG_DIR/platform.err.log" 2>/dev/null
}

case "${1:-}" in
  install)   cmd_install ;;
  uninstall) cmd_uninstall ;;
  stop)      cmd_stop ;;
  restart)   cmd_restart ;;
  status)    cmd_status ;;
  logs)      cmd_logs ;;
  shares-install) cmd_shares_install ;;
  *)
    sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
