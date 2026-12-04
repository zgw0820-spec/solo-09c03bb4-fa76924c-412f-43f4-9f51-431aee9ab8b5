#!/usr/bin/env bash
# 掉线清理演示：电表侧断开连接 -> 旧连接不可用但统计可查 -> 其他连接照常读表
#
# 用法：
#   docker compose up -d --build          # 先起服务
#   ./scripts/disconnect-demo.sh
#
# 本地无 Docker 时：
#   ./scripts/dev-up.sh
#   BASE_URL=http://127.0.0.1:8000 METER_URL=http://127.0.0.1:5021 ./scripts/disconnect-demo.sh
#
# 每个场景自建连接，可重复运行，不依赖默认连接 c1 此刻是否还活着。
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
# 电表控制口（sample.meter_server 的 METER_CONTROL_PORT，compose 内为 :5021）
METER_URL="${METER_URL:-http://meter:5021}"
METER_HOST="${METER_HOST:-meter}"
METER_PORT="${METER_PORT:-5020}"
JQ="cat"
if command -v jq >/dev/null 2>&1; then JQ="jq ."; fi

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
req() { curl -fsS "$@"; }
json_field() { python3 -c "import sys,json;print(json.load(sys.stdin)$1)"; }

new_conn() {
  req -X POST "${BASE_URL}/connections" \
    -H 'Content-Type: application/json' \
    -d "{\"host\":\"${METER_HOST}\",\"port\":${METER_PORT}}" | json_field '["connection"]'
}

say "0. 初始连接列表"
req "${BASE_URL}/connections" | eval "$JQ"

say "1. 准备：先开对照连接 B，再开要掉线的 A（A 是电表侧最近建立的连接）"
B=$(new_conn)
A=$(new_conn)
echo "B=${B}  A=${A}"
req "${BASE_URL}/meters/read?unit=1&address=200&timeout=2&connection=${B}" | eval "$JQ"
req "${BASE_URL}/meters/read?unit=1&address=100&timeout=2&connection=${A}" | eval "$JQ"

say "2. 在 A 上挂一个慢读（2 号表 800ms），然后让电表主动断开 A"
# 慢读的时限是 30s：断线清理正确的话，它会在断线瞬间以 503 结束而不是等满 30s
START=$(python3 -c 'import time;print(time.monotonic())')
curl -s -o /tmp/disc_slow.json -w "%{http_code}" \
  "${BASE_URL}/meters/read?unit=2&address=100&timeout=30&connection=${A}" \
  >/tmp/disc_slow.code 2>/tmp/disc_slow.err &
SLOW_PID=$!
sleep 0.2

echo "--- POST ${METER_URL}/disconnect-latest ---"
req -X POST "${METER_URL}/disconnect-latest" | eval "$JQ"

wait "$SLOW_PID" || true
python3 - "$START" <<'PY'
import json, sys, time
elapsed = round(time.monotonic() - float(sys.argv[1]), 2)
code = open("/tmp/disc_slow.code").read().strip() or "?"
print(f"    慢读在断线后 {elapsed}s 结束（HTTP {code}），而不是等满 30s 超时")
try:
    body = json.load(open("/tmp/disc_slow.json"))
    print("    read response:", json.dumps(body, ensure_ascii=False))
except Exception:
    err = open("/tmp/disc_slow.err").read().strip()
    print("    read response:", err or "(no body)")
PY

say "3. 等事务号的请求也因断线立刻结束（不必等各自 30s 时限）"
# 开 D，用 timeout=30 的慢读占满池（池大小 3），再排入 3 个等号请求：
# 断线后这些等号请求必须立刻 503，而不是睡到 30s。
D=$(new_conn)
for i in 1 2 3; do
  curl -s -o "/tmp/disc_wait_${i}.json" -w "%{http_code}" \
    "${BASE_URL}/meters/read?unit=2&address=20${i}&timeout=30&connection=${D}" \
    >"/tmp/disc_wait_${i}.code" &
done
sleep 0.2
curl -s -o /tmp/disc_wait_4.json -w "%{http_code}" \
  "${BASE_URL}/meters/read?unit=1&address=204&timeout=30&connection=${D}" \
  >/tmp/disc_wait_4.code &
WAIT4=$!
sleep 0.1
START2=$(python3 -c 'import time;print(time.monotonic())')
echo "--- 断开 D（电表侧最近建立的一条）---"
req -X POST "${METER_URL}/disconnect-latest" | eval "$JQ"
wait "$WAIT4" || true
python3 - "$START2" <<'PY'
import sys, time
elapsed = round(time.monotonic() - float(sys.argv[1]), 2)
code = open("/tmp/disc_wait_4.code").read().strip() or "?"
print(f"    事务号池已满，等号请求在断线后 {elapsed}s 结束（HTTP {code}）")
PY

say "4. 连接列表：A/D 不可用（pending=0、tids_available=0），B 仍可用"
req "${BASE_URL}/connections" | eval "$JQ"

say "5. 按旧连接号 A 查统计：200，累计统计仍在，不是 500"
req "${BASE_URL}/connections/${A}/stats" | eval "$JQ"

say "6. 用旧连接号 A 读表：503 connection is not alive（不是 500）"
curl -s -o /tmp/disc_read.json -w "http_status=%{http_code}\n" \
  "${BASE_URL}/meters/read?unit=1&address=100&timeout=1&connection=${A}"
cat /tmp/disc_read.json; echo

say "7. 其他连接 B 照常读表；再新开 C 也照常读表"
req "${BASE_URL}/meters/read?unit=1&address=300&timeout=2&connection=${B}" | eval "$JQ"
C=$(new_conn)
echo "C=${C}"
req "${BASE_URL}/meters/read?unit=3&address=100&timeout=2&connection=${C}" | eval "$JQ"

say "8. 复查 A 的统计：仍是断线时的累计值（在途 0、可用号 0）"
req "${BASE_URL}/connections/${A}/stats" | eval "$JQ"

say "演示完成"
