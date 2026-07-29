#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p logs

log_file="${FEISHU_AI_COACH_LOG_FILE:-logs/feishu-ai-coach.log}"
touch "$log_file"

{
  echo
  echo "=== Feishu AI Coach start $(date '+%Y-%m-%d %H:%M:%S') ==="
  npm start
} 2>&1 | tee -a "$log_file"

exit "${PIPESTATUS[0]}"
