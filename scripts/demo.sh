#!/usr/bin/env bash
# 一键启动演示拓扑：1 个模拟上游 + 1 个发布器 + 3 个可独立启停的本地代理。
# 所有进程日志与数据都在 .run/demo/ 下；用 scripts/stop-demo.sh 停止。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RUN="$ROOT/.run/demo"
mkdir -p "$RUN/logs" "$RUN/pids" "$RUN/data" "$RUN/ports"

NODE_BIN="${NODE:-node}"
STRIP_FLAG="--experimental-strip-types"

UPSTREAM_PORT="${UPSTREAM_PORT:-9100}"
PUBLISHER_PORT="${PUBLISHER_PORT:-8787}"
P1_PORT="${P1_PORT:-9201}"
P2_PORT="${P2_PORT:-9202}"
P3_PORT="${P3_PORT:-9203}"

PUBLISHER_URL="http://127.0.0.1:${PUBLISHER_PORT}"
UPSTREAM_URL="http://127.0.0.1:${UPSTREAM_PORT}"

start_process() {
  local name="$1"; shift
  local pidfile="$RUN/pids/${name}.pid"
  if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "[demo] $name 已在运行 (pid=$(cat "$pidfile"))，跳过"
    return 0
  fi
  echo "[demo] 启动 $name ..."
  nohup "$NODE_BIN" $STRIP_FLAG "$@" >"$RUN/logs/${name}.log" 2>&1 &
  echo $! >"$pidfile"
}

wait_health() {
  local url="$1" tries="${2:-100}"
  for _ in $(seq 1 "$tries"); do
    if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then return 0; fi
    sleep 0.2
  done
  echo "[demo] 等待健康检查超时: $url" >&2
  return 1
}

# 1) 模拟上游
start_process upstream "$ROOT/src/upstream/main.ts" \
  --port "$UPSTREAM_PORT" \
  --data-dir "$RUN/data/upstream" \
  --port-file "$RUN/ports/upstream.json"
wait_health "$UPSTREAM_URL/healthz"

# 预置演示素材（仅在素材不存在时写入，保证脚本可重复执行、重启不改变已有版本）
seed_asset() {
  local id="$1" content="$2" delay="${3:-0}"
  if curl -fsS "$UPSTREAM_URL/__admin/assets" 2>/dev/null | grep -q "\"id\": \"$id\""; then
    echo "[demo] 素材 $id 已存在，跳过预置"
    return 0
  fi
  curl -fsS -X PUT "$UPSTREAM_URL/__admin/assets/$id" \
    -H 'content-type: application/json' \
    -d "{\"content\":\"$content\",\"contentType\":\"text/plain\",\"delayMs\":$delay}" >/dev/null
  echo "[demo] 已预置素材 $id (delay=${delay}ms)"
}
seed_asset banner "BANNER-CONTENT-v1"
seed_asset logo "LOGO-CONTENT-v1"
seed_asset slow "SLOW-ASSET" 500
echo "[demo] 上游素材就绪: banner / logo / slow(delay=500ms)"

# 2) 发布器
start_process publisher "$ROOT/src/publisher/main.ts" \
  --port "$PUBLISHER_PORT" \
  --data-dir "$RUN/data/publisher" \
  --port-file "$RUN/ports/publisher.json"
wait_health "$PUBLISHER_URL/healthz"

# 3) 三个代理（各自独立缓存目录，可单独 kill 后重新执行本脚本或手动重启）
start_process proxy-1 "$ROOT/src/proxy/main.ts" \
  --id proxy-1 --port "$P1_PORT" \
  --publisher "$PUBLISHER_URL" --upstream "$UPSTREAM_URL" \
  --cache-dir "$RUN/data/proxy-1" --poll-ms 100 \
  --port-file "$RUN/ports/proxy-1.json"
start_process proxy-2 "$ROOT/src/proxy/main.ts" \
  --id proxy-2 --port "$P2_PORT" \
  --publisher "$PUBLISHER_URL" --upstream "$UPSTREAM_URL" \
  --cache-dir "$RUN/data/proxy-2" --poll-ms 100 \
  --port-file "$RUN/ports/proxy-2.json"
start_process proxy-3 "$ROOT/src/proxy/main.ts" \
  --id proxy-3 --port "$P3_PORT" \
  --publisher "$PUBLISHER_URL" --upstream "$UPSTREAM_URL" \
  --cache-dir "$RUN/data/proxy-3" --poll-ms 100 \
  --port-file "$RUN/ports/proxy-3.json"

wait_health "http://127.0.0.1:${P1_PORT}/__proxy/healthz"
wait_health "http://127.0.0.1:${P2_PORT}/__proxy/healthz"
wait_health "http://127.0.0.1:${P3_PORT}/__proxy/healthz"
sleep 0.4  # 等首轮心跳注册

cat <<EOF

[demo] 拓扑已启动：
  模拟上游   $UPSTREAM_URL            (日志 $RUN/logs/upstream.log)
  发布器     $PUBLISHER_URL           (日志 $RUN/logs/publisher.log)
  代理 proxy-1 http://127.0.0.1:$P1_PORT
  代理 proxy-2 http://127.0.0.1:$P2_PORT
  代理 proxy-3 http://127.0.0.1:$P3_PORT
  数据/缓存  $RUN/data

接下来可以执行：
  # 查看已注册代理与实际生效版本（此时还没有发布，配置为 empty）
  npm run cli -- proxies --publisher $PUBLISHER_URL

  # 创建分批发布（三批：proxy-1 / proxy-2 / proxy-3）
  npm run cli -- release-create --file examples/release.json --publisher $PUBLISHER_URL
  npm run cli -- release-list  --publisher $PUBLISHER_URL
  npm run cli -- release-get   --id rel-1 --publisher $PUBLISHER_URL

  # 发请求看 HIT/MISS（响应头 X-Cache-Status / X-Cache-Revision）
  curl -i http://127.0.0.1:$P1_PORT/banner
  curl -i http://127.0.0.1:$P1_PORT/banner-alias

  # 更新上游素材 -> 确认失效 -> 再请求
  npm run cli -- upstream-update --upstream $UPSTREAM_URL --asset banner --content BANNER-CONTENT-v2
  npm run cli -- invalidate --publisher $PUBLISHER_URL --asset banner
  curl -i http://127.0.0.1:$P2_PORT/banner

  # 暂停 / 继续 / 回退（把 examples/release-v2.json 发布后试）
  npm run cli -- release-create --file examples/release-v2.json --publisher $PUBLISHER_URL
  npm run cli -- pause   --id rel-2 --publisher $PUBLISHER_URL
  npm run cli -- resume  --id rel-2 --publisher $PUBLISHER_URL
  npm run cli -- rollback --id rel-2 --publisher $PUBLISHER_URL

停止全部演示进程： bash scripts/stop-demo.sh
EOF
