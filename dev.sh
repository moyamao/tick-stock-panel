#!/usr/bin/env bash
# tickflow-stock-panel — 一键启动前后端
#
# 用法:
#   ./dev.sh                          # 默认 backend:3018  frontend:3011
#   BACKEND_PORT=8000 ./dev.sh        # 改后端端口
#   FRONTEND_PORT=5173 ./dev.sh       # 改前端端口
#
# Ctrl-C 同时关闭两端。

set -euo pipefail

# 运行方式探测 ────────────────────────────────────────────────────────────
# launchd (com.mhy.tsp.platform, KeepAlive=true) 直接 exec 本脚本, 所以父进程是
# PID 1; 同时 launchd 会给托管的 job 注入 XPC_SERVICE_NAME。两者任一命中即视为托管。
# 托管模式必须额外做健康探测: launchd 只认「主进程还活着」, 它不知道里面的 vite
# 已经死了 —— 那正是「后端 API 通、面板打不开」的成因。
LAUNCHD_MANAGED=0
if [ "${PPID:-0}" -eq 1 ] || [ -n "${XPC_SERVICE_NAME:-}" ]; then
  LAUNCHD_MANAGED=1
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKEND_DIR="$ROOT/backend"
FRONTEND_DIR="$ROOT/frontend"

# Read only the launcher-owned keys from .env. Do not source the whole file:
# .env is data, not a shell script, and may contain values that are unsafe or
# invalid as Bash syntax. Exported environment variables keep highest priority.
read_dotenv_value() {
  local key="$1"
  if [[ ! -f "$ROOT/.env" ]]; then
    return 0
  fi
  awk -v wanted="$key" '
    $0 ~ "^[[:space:]]*" wanted "[[:space:]]*=" {
      sub(/^[^=]*=/, "")
      sub(/[[:space:]]+#.*$/, "")
      gsub(/^[[:space:]]+|[[:space:]]+$/, "")
      if (($0 ~ /^".*"$/) || ($0 ~ /^\047.*\047$/)) {
        $0 = substr($0, 2, length($0) - 2)
      }
      print
      exit
    }
  ' "$ROOT/.env"
}

ENV_HOST="$(read_dotenv_value HOST)"
ENV_PORT="$(read_dotenv_value PORT)"
BACKEND_HOST="${HOST:-${ENV_HOST:-0.0.0.0}}"
# Keep BACKEND_PORT as a backwards-compatible explicit override.
BACKEND_PORT="${BACKEND_PORT:-${PORT:-${ENV_PORT:-3018}}}"
FRONTEND_PORT="${FRONTEND_PORT:-3011}"
UVICORN_ENV_ARGS=()
if [[ -f "$ROOT/.env" ]]; then
  UVICORN_ENV_ARGS=(--env-file "$ROOT/.env")
fi
DISPLAY_HOST="$BACKEND_HOST"
if [[ "$DISPLAY_HOST" == "0.0.0.0" || "$DISPLAY_HOST" == "::" ]]; then
  DISPLAY_HOST="localhost"
fi

# Match Docker's BACKEND_EXTRAS behavior so old CPUs can select Polars'
# rtcompat runtime before the backend starts. An exported value wins over .env.
if [[ -z "${BACKEND_EXTRAS+x}" && -f "$ROOT/.env" ]]; then
  BACKEND_EXTRAS="$(read_dotenv_value BACKEND_EXTRAS)"
fi
BACKEND_EXTRAS="${BACKEND_EXTRAS:-}"
backend_extras=()
if [[ -n "$BACKEND_EXTRAS" ]]; then
  read -r -a backend_extras <<< "$BACKEND_EXTRAS"
fi

BLUE='\033[0;34m'
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[0;33m'
GRAY='\033[0;90m'
NC='\033[0m'

info()  { echo -e "${GRAY}[dev]${NC} $*"; }
ok()    { echo -e "${GREEN}[dev]${NC} $*"; }
warn()  { echo -e "${YELLOW}[dev]${NC} $*"; }
err()   { echo -e "${RED}[dev]${NC} $*" >&2; }

# ===== 1. 依赖检查 =====
require_cmd() {
  local cmd="$1" hint="$2"
  if ! command -v "$cmd" >/dev/null 2>&1; then
    err "$cmd 未安装"
    echo "       安装方式:$hint"
    exit 1
  fi
}

require_cmd uv   "curl -LsSf https://astral.sh/uv/install.sh | sh"
require_cmd pnpm "npm i -g pnpm   或   corepack enable && corepack prepare pnpm@9 --activate"

# ===== 2. 端口占用检查 —— 占用就直接 kill =====
free_port() {
  local name="$1" port="$2"
  local pids
  pids=$(lsof -nP -tiTCP:"$port" -sTCP:LISTEN 2>/dev/null || true)
  if [ -z "$pids" ]; then
    return 0
  fi
  warn "端口 $port($name)被占用,kill 现有进程 PID: $(echo "$pids" | xargs)"
  # 先 TERM
  echo "$pids" | xargs kill 2>/dev/null || true
  sleep 1
  # 还活着就 KILL
  pids=$(lsof -nP -tiTCP:"$port" -sTCP:LISTEN 2>/dev/null || true)
  if [ -n "$pids" ]; then
    warn "TERM 没杀掉,改用 KILL -9"
    echo "$pids" | xargs kill -9 2>/dev/null || true
    sleep 1
  fi
  # 再确认一次
  pids=$(lsof -nP -tiTCP:"$port" -sTCP:LISTEN 2>/dev/null || true)
  if [ -n "$pids" ]; then
    err "端口 $port 仍被占用 — kill 失败。请手动处理:lsof -i :$port"
    exit 1
  fi
  ok "端口 $port 已释放"
}
# 按本仓库 venv 的绝对路径识别整组后端进程。
# uvicorn --reload 的监听 socket 由 reloader 父进程创建并传给 server 子进程:
# 只 kill 监听者会让父进程立刻重生一个新子进程, 旧实例根本没退出 —— 每次重启
# 就多叠一套常驻 1GB+ 的后端。这里把父、子一起结束。
# 只处理同一端口的实例: 换端口再起一个 (如临时开 8000 调试) 不该被顺手杀掉。
kill_repo_backends() {
  local pattern="$BACKEND_DIR/(\.uv/)?\.venv/bin/python -m uvicorn app.main:app"
  local pids others=""
  pids=$(pgrep -f "$pattern" 2>/dev/null || true)
  if [ -z "$pids" ]; then
    return 0
  fi
  local to_kill=""
  local pid cmd
  for pid in $pids; do
    cmd=$(ps -o command= -p "$pid" 2>/dev/null || true)
    if [[ "$cmd" == *"--port $BACKEND_PORT"* ]]; then
      to_kill="$to_kill $pid"
    else
      others="$others $pid"
    fi
  done
  if [ -n "$others" ]; then
    warn "检测到其他端口上的本项目后端实例 (PID:$others), 未处理。"
    warn "如需一并结束: kill$others"
  fi
  if [ -z "$to_kill" ]; then
    return 0
  fi
  warn "结束本项目同端口后端实例 PID:$(echo "$to_kill" | xargs)"
  echo "$to_kill" | xargs kill 2>/dev/null || true
  sleep 1
  local left
  left=$(echo "$to_kill" | xargs -n1 sh -c 'kill -0 "$0" 2>/dev/null && echo "$0"' || true)
  if [ -n "$left" ]; then
    echo "$left" | xargs kill -9 2>/dev/null || true
    sleep 1
  fi
  return 0
}

# 先按仓库路径结束整组后端, 再查端口:
# 反过来的话 free_port 会先杀掉监听者 (reload 的子进程), 父进程随即重生一个,
# 端口检查看到的又是新进程。
kill_repo_backends
free_port backend  "$BACKEND_PORT"
free_port frontend "$FRONTEND_PORT"

# ===== 3. 依赖安装 =====
# 先在项目环境之外选出可用的解释器，避免 uv 在检查旧环境之前重建它。
# macOS 自带的 Bash 3.2 在 set -u 下需要保护空数组展开。
backend_env="$(
  cd "$BACKEND_DIR"
  uv run --no-project --no-config --python 'cpython>=3.11,<3.15' \
    python -I "$ROOT/scripts/dev_backend.py" ${backend_extras[@]+"${backend_extras[@]}"}
)" || { err "后端环境准备失败，请检查 uv 和 CPython 3.11 至 3.14 的安装。"; exit 1; }
BACKEND_VENV="$BACKEND_DIR/$backend_env"

# 前端依赖变化时重新安装 node_modules。
if command -v sha256sum >/dev/null 2>&1; then
  sha256_cmd=(sha256sum)
else
  sha256_cmd=(shasum -a 256)  # macOS 默认只有 shasum
fi
deps_fingerprint() {
  local label="$1"; shift
  local f
  {
    echo "label:$label"
    for f in "$@"; do
      if [ -f "$f" ]; then cat "$f"; else echo "missing:$f"; fi
    done
  } | "${sha256_cmd[@]}" | cut -d' ' -f1
}
deps_stale() {
  local stamp="$1" label="$2"; shift 2
  [ "$(deps_fingerprint "$label" "$@")" != "$(cat "$stamp" 2>/dev/null || true)" ]
}

FRONTEND_MODULES="$FRONTEND_DIR/node_modules"
FRONTEND_DEPS_STAMP="$FRONTEND_MODULES/.tsp-deps-stamp"
frontend_sync_reason=""
if [ ! -d "$FRONTEND_MODULES" ]; then
  frontend_sync_reason="前端首次启动 — 安装 Node 依赖..."
elif deps_stale "$FRONTEND_DEPS_STAMP" "" "$FRONTEND_DIR/package.json" "$FRONTEND_DIR/pnpm-lock.yaml"; then
  frontend_sync_reason="前端 package.json / pnpm-lock.yaml 自上次安装后有变化 (git pull?) — 重新安装 Node 依赖..."
fi
if [ -n "$frontend_sync_reason" ]; then
  info "$frontend_sync_reason"
  ( cd "$FRONTEND_DIR" && pnpm install --frozen-lockfile )
  deps_fingerprint "" "$FRONTEND_DIR/package.json" "$FRONTEND_DIR/pnpm-lock.yaml" > "$FRONTEND_DEPS_STAMP" 2>/dev/null || true
  ok "前端依赖装好了"
fi

# ===== 4. 启动 + 日志前缀 =====
PIDS=()

# 结束整棵子树: 只 kill 子 shell 自己会把 uvicorn/vite 留在原地变成孤儿
# (实测存在存活数天的残留 vite)。递归先杀后代再杀父进程。
kill_tree() {
  local pid="$1" child
  for child in $(pgrep -P "$pid" 2>/dev/null || true); do
    kill_tree "$child"
  done
  kill "$pid" 2>/dev/null || true
}

cleanup() {
  echo
  info "关闭服务..."
  for pid in "${PIDS[@]:-}"; do
    if [ -n "$pid" ]; then
      kill_tree "$pid"
    fi
  done
  # 等子进程退出,避免孤儿
  wait 2>/dev/null || true
  ok "已退出"
  exit 0
}
trap cleanup INT TERM

# 用 awk 加前缀(macOS sed 没有 -u line-buffered,改用 awk + fflush 兼容)
prefix_awk() {
  awk -v p="$1" '{ print p $0; fflush() }'
}

echo
echo -e "${BLUE}╭──────────────────────────────────────────────╮${NC}"
echo -e "${BLUE}│${NC}  ${GREEN}tickflow-stock-panel${NC}                        ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}                                              ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}  backend   ${YELLOW}http://$DISPLAY_HOST:$BACKEND_PORT${NC}          ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}  frontend  ${YELLOW}http://$DISPLAY_HOST:$FRONTEND_PORT${NC}          ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}                                              ${BLUE}│${NC}"
echo -e "${BLUE}│${NC}  Ctrl-C 同时关闭两端                          ${BLUE}│${NC}"
echo -e "${BLUE}╰──────────────────────────────────────────────╯${NC}"
echo

(
  cd "$BACKEND_DIR"
  export VIRTUAL_ENV="$BACKEND_VENV" PATH="$BACKEND_VENV/bin:$PATH"
  "$BACKEND_VENV/bin/python" -m uvicorn app.main:app ${UVICORN_ENV_ARGS[@]+"${UVICORN_ENV_ARGS[@]}"} --reload \
    --host "$BACKEND_HOST" --port "$BACKEND_PORT" 2>&1 \
    | prefix_awk "$(printf "${BLUE}[backend ]${NC} ")"
) &
PIDS+=("$!")

(
  cd "$FRONTEND_DIR"
  BACKEND_HOST="$BACKEND_HOST" BACKEND_PORT="$BACKEND_PORT" \
    pnpm dev --host "$BACKEND_HOST" --port "$FRONTEND_PORT" 2>&1 \
    | prefix_awk "$(printf "${GREEN}[frontend]${NC} ")"
) &
PIDS+=("$!")

# ===== 4.5 防睡眠 (手机/外网访问的前提) =====
# 面板要能被手机通过 Tailscale 随时访问, 服务就得常驻; 但本机电源策略是
# sleep=1min, 闲置一分钟系统即睡眠, 网络随即断开。用 caffeinate -s 兜住:
#   - -s 只在 AC 电源下阻止「系统空闲睡眠」; 拔电后仍可正常睡眠, 不牺牲续航
#   - 不单独注册 launchd job: 本机对新注册一律返回 "5: Input/output error"
#     (plist 经 plutil 校验通过也一样, 只有既有的 com.mhy.tsp.platform 能跑),
#     所以挂在已被托管的 dev.sh 进程树下, 由 cleanup 的 kill_tree 统一回收。
#   - 合盖(clamshell)仍会睡, 那是硬件行为, 需 `sudo pmset -a disablesleep 1` 才能免除。
# 想临时关掉: TSP_KEEP_AWAKE=0 ./dev.sh
if [ "${TSP_KEEP_AWAKE:-1}" = "1" ] && command -v caffeinate >/dev/null 2>&1; then
  caffeinate -s &
  PIDS+=("$!")
fi

# ===== 5. 生命周期守护 =====
# 原来的写法是 `if wait -n; then cleanup; else wait; fi`，这里有两个必须修掉的坑:
#   1) macOS /bin/bash 是 3.2.57，没有 `wait -n` (4.3+ 才有)。它会报 invalid option
#      并返回 127，于是 if 判假、走 else 的 `wait`，等于「等两端都退出」。
#      结果: 前端被 kill -9 后脚本仍卡在 wait 里不退出，launchd 看到主进程健在
#      就不会重启 —— 面板永久打不开，而后端 API 一直是通 200 的。这就是现场。
#   2) 即使有 wait -n，`wait -n` 的返回值是「第一个退出的作业的退出状态」。
#      子进程被信号杀掉时返回 137，非 0 同样会让 if 判假，退化成 wait 全部。
#      想判断「是不是有进程结束了」不能用退出码，只能靠轮询存活。
# 所以统一改成显式判断，不再依赖 wait -n 的语义。

probe_ok() {
  curl -sf -m "${HEALTH_PROBE_TIMEOUT:-8}" -o /dev/null "$1" >/dev/null 2>&1
}

if [ "$LAUNCHD_MANAGED" = "1" ]; then
  # 判定口径: 从「连续 N 次探测失败」改成「连续不可用时长超阈值」。
  # 旧的 3 次 × 15s = 45s 容忍度会被两类完全正常的事件打成误判:
  #   1) uvicorn --reload: 保存代码后后端要 8~12s 才回来, 期间探测必失败;
  #      连着改几个文件就能攒够 3 次 → dev.sh 主动退出 → launchd 重新拉起
  #      (又要 60s 宽限 + 7s prewarm), 于是「改代码越勤, 面板重启越频繁」。
  #      这正是 launchctl 里 runs=13 的来源。
  #   2) matrix cache prewarm / 每日流水线 / 盘中全量计算: 后台线程抢 GIL,
  #      单 worker 下普通接口可能被拖到秒级甚至超时, 同样被计成「失败」。
  # 另外后端探针从 /api/strategies 换成 /health: 后者纯内存返回, 不碰数据库、
  # 不碰策略引擎, 实测 2~4ms; 前者在重载/流水线期间会被拖到秒级。
  # 只有「真挂死」才会让 /health 连续几分钟都不通。
  BACKEND_DOWN_LIMIT="${HEALTH_BACKEND_DOWN_LIMIT:-180}"
  FRONTEND_DOWN_LIMIT="${HEALTH_FRONTEND_DOWN_LIMIT:-90}"

  info "运行方式: launchd 托管 — 启用健康探测 (前端 $FRONTEND_PORT / 后端 $BACKEND_PORT)"
  info "宽限 ${HEALTH_GRACE:-60}s, 每 ${HEALTH_INTERVAL:-15}s 探一次; 后端连续不可用 ${BACKEND_DOWN_LIMIT}s / 前端 ${FRONTEND_DOWN_LIMIT}s 才重启"

  # 启动宽限: vite 冷启动、uvicorn 能力探测(约 7s)都要时间, 立即探测会误判
  sleep "${HEALTH_GRACE:-60}"

  # 用 -1 表示「当前可用」: $SECONDS 可以是 0, 用 0 当哨兵会和「刚失败」撞车,
  # 导致同一个时刻重复打印「开始计时」。
  backend_down_since=-1
  frontend_down_since=-1
  while true; do
    now=$SECONDS

    if probe_ok "http://127.0.0.1:$BACKEND_PORT/health"; then
      if [ "$backend_down_since" -ge 0 ]; then
        ok "后端已恢复 (不可用 $((now - backend_down_since))s)"
        backend_down_since=-1
      fi
    else
      if [ "$backend_down_since" -lt 0 ]; then
        backend_down_since=$now
        warn "后端探测失败, 开始计时 (需连续 ${BACKEND_DOWN_LIMIT}s 才重启)"
      else
        warn "后端不可用 $((now - backend_down_since))s / ${BACKEND_DOWN_LIMIT}s"
      fi
    fi

    if probe_ok "http://127.0.0.1:$FRONTEND_PORT/"; then
      if [ "$frontend_down_since" -ge 0 ]; then
        ok "前端已恢复 (不可用 $((now - frontend_down_since))s)"
        frontend_down_since=-1
      fi
    else
      if [ "$frontend_down_since" -lt 0 ]; then
        frontend_down_since=$now
        warn "前端探测失败, 开始计时 (需连续 ${FRONTEND_DOWN_LIMIT}s 才重启)"
      else
        warn "前端不可用 $((now - frontend_down_since))s / ${FRONTEND_DOWN_LIMIT}s"
      fi
    fi

    if [ "$backend_down_since" -ge 0 ] && \
       [ $((now - backend_down_since)) -ge "$BACKEND_DOWN_LIMIT" ]; then
      err "后端连续 $((now - backend_down_since))s 无响应, 主动退出以便 launchd 拉起新实例"
      cleanup
    fi
    if [ "$frontend_down_since" -ge 0 ] && \
       [ $((now - frontend_down_since)) -ge "$FRONTEND_DOWN_LIMIT" ]; then
      err "前端连续 $((now - frontend_down_since))s 无响应, 主动退出以便 launchd 拉起新实例"
      cleanup
    fi

    sleep "${HEALTH_INTERVAL:-15}"
  done
fi

# 手动在终端跑: 任一进程结束就带走另一个 (Ctrl-C 走 trap)。
# bash 3.2 没有 wait -n，用轮询存活代替。
_bash_has_wait_n=0
if [ "${BASH_VERSINFO[0]:-0}" -gt 4 ] || \
   { [ "${BASH_VERSINFO[0]:-0}" -eq 4 ] && [ "${BASH_VERSINFO[1]:-0}" -ge 3 ]; }; then
  _bash_has_wait_n=1
fi

if [ "$_bash_has_wait_n" = "1" ]; then
  wait -n 2>/dev/null || true
  warn "其中一个进程退出,正在关闭另一个..."
  cleanup
else
  while true; do
    _alive=0
    for _pid in "${PIDS[@]:-}"; do
      if [ -n "$_pid" ] && kill -0 "$_pid" 2>/dev/null; then
        _alive=$((_alive + 1))
      fi
    done
    if [ "$_alive" -lt "${#PIDS[@]}" ]; then
      warn "有进程退出($_alive/${#PIDS[@]} 存活),正在关闭其余..."
      cleanup
    fi
    sleep 3
  done
fi
