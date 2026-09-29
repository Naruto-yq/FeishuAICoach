#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SCREEN_NAME="${FEISHU_AI_COACH_SCREEN_NAME:-feishu-ai-coach}"
LOG_FILE="${FEISHU_AI_COACH_LOG_FILE:-logs/feishu-ai-coach.log}"
PATH_VALUE="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin:${PATH:-}"

cd "$ROOT_DIR"
mkdir -p "$(dirname "$LOG_FILE")"
touch "$LOG_FILE"

log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE"
}

screen_sessions() {
  screen -ls 2>/dev/null | awk -v name="$SCREEN_NAME" 'index($1, "." name) > 0 { print $1 }'
}

process_cwd() {
  local pid="$1"
  lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | awk '/^n/ { sub(/^n/, ""); print; exit }'
}

candidate_pids() {
  ps -axo pid=,command= |
    awk '
      /node src\/index\.js|refresh-feishu-minutes-cookie\.js|start-with-logs\.sh|tee -a logs\/feishu-ai-coach\.log/ &&
      !/awk / &&
      !/restart-bot\.sh/ {
        print $1
      }
    ' |
    sort -u
}

kill_residual_processes() {
  local signal="$1"
  local killed=0

  while read -r pid; do
    [[ -n "$pid" ]] || continue
    if [[ "$(process_cwd "$pid")" == "$ROOT_DIR" ]]; then
      if kill "-$signal" "$pid" 2>/dev/null; then
        log "已发送 $signal 给残留机器人进程 PID=$pid"
        killed=1
      fi
    fi
  done < <(candidate_pids)

  return "$killed"
}

stop_existing_bot() {
  local found_session=0

  while read -r session; do
    [[ -n "$session" ]] || continue
    found_session=1
    log "关闭 screen 会话：$session"
    screen -S "$session" -X quit 2>/dev/null || true
  done < <(screen_sessions)

  if [[ "$found_session" -eq 0 ]]; then
    log "没有发现名为 $SCREEN_NAME 的 screen 会话"
  fi

  sleep 1
  kill_residual_processes TERM || true

  for _ in 1 2 3 4 5; do
    if [[ -z "$(candidate_pids)" ]]; then
      return 0
    fi
    sleep 1
  done

  if [[ -n "$(candidate_pids)" ]]; then
    log "仍有残留进程，执行强制清理"
    kill_residual_processes KILL || true
  fi
}

start_bot() {
  local quoted_root
  quoted_root="$(printf '%q' "$ROOT_DIR")"
  log "启动 screen 会话：$SCREEN_NAME"
  screen -dmS "$SCREEN_NAME" zsh -lc "export PATH=$PATH_VALUE; cd $quoted_root; ./scripts/start-with-logs.sh"
}

show_status() {
  local screen_output

  log "当前 screen："
  screen_output="$(screen -ls 2>/dev/null || true)"
  if grep -q "$SCREEN_NAME" <<<"$screen_output"; then
    grep "$SCREEN_NAME" <<<"$screen_output" | tee -a "$LOG_FILE"
  else
    log "未发现 $SCREEN_NAME screen 会话"
  fi

  log "当前机器人进程："
  ps -axo pid,ppid,etime,command |
    grep -E 'node src/index|feishu-ai-coach|start-with-logs' |
    grep -v grep |
    tee -a "$LOG_FILE" || log "未发现机器人进程"
}

log "=== Feishu AI Coach restart begin ==="
stop_existing_bot
start_bot
sleep 2
show_status
log "=== Feishu AI Coach restart done ==="
