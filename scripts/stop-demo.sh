#!/usr/bin/env bash
# 停止 scripts/demo.sh 启动的全部进程（按 pid 文件优雅 SIGTERM，必要时 SIGKILL）。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN="$ROOT/.run/demo"

if [[ ! -d "$RUN/pids" ]]; then
  echo "[stop-demo] 未找到 $RUN/pids，没有由 demo.sh 启动的进程"
  exit 0
fi

for pidfile in "$RUN"/pids/*.pid; do
  [[ -e "$pidfile" ]] || continue
  name="$(basename "$pidfile" .pid)"
  pid="$(cat "$pidfile" 2>/dev/null || true)"
  if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
    echo "[stop-demo] 停止 $name (pid=$pid) ..."
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      echo "[stop-demo] $name 未退出，发送 SIGKILL"
      kill -KILL "$pid" 2>/dev/null || true
    fi
  fi
  rm -f "$pidfile"
done

echo "[stop-demo] 全部演示进程已停止（数据与缓存保留在 $RUN/data，下次启动可继续）"
