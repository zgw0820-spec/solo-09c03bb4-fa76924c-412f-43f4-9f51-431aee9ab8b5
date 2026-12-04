#!/usr/bin/env bash
# 厂务 Modbus 网关演示（事务号池已缩小为 3，docker-compose.yml 内配置）
#
# 用法：
#   docker compose up -d --build          # 先起服务
#   ./scripts/demo.sh                     # 跑全部演示
#
# 本地无 Docker 时：
#   ./scripts/dev-up.sh                   # 后台起电表+网关（venv）
#   BASE_URL=http://127.0.0.1:8000 ./scripts/demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
# compose 网络内电表主机名为 meter；本地 venv 模式设 METER_HOST=127.0.0.1
METER_HOST="${METER_HOST:-meter}"
METER_PORT="${METER_PORT:-5020}"
JQ="cat"
if command -v jq >/dev/null 2>&1; then JQ="jq ."; fi

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
req() { curl -fsS "$@"; }

say "0. 健康检查 / 默认连接"
req "${BASE_URL}/health" | eval "$JQ"
req "${BASE_URL}/connections" | eval "$JQ"

say "1. 一条连接并发读三只表：慢表(800ms)不能挡住快表(50ms)"
# 同时发三个请求，观察总耗时≈最慢的一只而非三者累加；
# 三个事务号各不相同，回包乱序但各自正确配对。
time (
  req "${BASE_URL}/meters/read?unit=2&address=100&timeout=3" | eval "$JQ" &
  req "${BASE_URL}/meters/read?unit=1&address=100&timeout=3" | eval "$JQ" &
  req "${BASE_URL}/meters/read?unit=3&address=100&timeout=3" | eval "$JQ" &
  wait
)

say "2. 超时：9号黑表 0.5s 不回 -> ok=false, reason=timeout，仍带事务号"
req "${BASE_URL}/meters/read?unit=9&address=42&timeout=0.5" | eval "$JQ"

say "3. 迟到回包不能算到新请求上（同一只表 9、同一地址 42，连发两次）"
# 先在电表侧开启迟到回包模式（2 秒后回）。compose 里默认关闭，
# 这里通过环境变量演示时需用 BLACK_REPLY_AFTER_MS=2000 重启 meter：
#   BLACK_REPLY_AFTER_MS=2000 docker compose up -d meter
req "${BASE_URL}/meters/read?unit=9&address=42&timeout=0.5" | eval "$JQ"
echo "--- 第二个请求立刻再发，必须再次独立超时，而不是吃到前一个的迟到包 ---"
req "${BASE_URL}/meters/read?unit=9&address=42&timeout=0.5" | eval "$JQ"
echo "--- 等迟到包到达后看统计：stray_frames 应增加，graveyard 有记录 ---"
sleep 2.5
req "${BASE_URL}/connections/c1/stats" | eval "$JQ"

say "4. 事务号池(=3)用尽：新请求不等迟到回包，到点报 503"
# 并发 4 个：3 个占满 TID（其中黑表占住不放到超时），第 4 个 0.3s 内拿不到号
for i in 1 2 3; do
  req "${BASE_URL}/meters/read?unit=9&address=7&timeout=2" >/dev/null &
done
sleep 0.2
echo "--- 池已满，下面这个请求应快速返回 503 pool exhausted ---"
curl -s -o /tmp/demo_pool.json -w "http_status=%{http_code}\n" \
  "${BASE_URL}/meters/read?unit=1&address=7&timeout=0.3"
cat /tmp/demo_pool.json | eval "$JQ"
wait
echo "--- 黑表 2s 超时后 TID 立即回池，新请求无需等迟到包即可成功 ---"
req "${BASE_URL}/meters/read?unit=1&address=7&timeout=3" | eval "$JQ"

say "5. 换连接不影响旧连接上还没超时的读表"
NEW=$(req -X POST "${BASE_URL}/connections" \
  -H 'Content-Type: application/json' \
  -d "{\"host\":\"${METER_HOST}\",\"port\":${METER_PORT}}" | python3 -c 'import sys,json;print(json.load(sys.stdin)["connection"])')
echo "new connection: ${NEW}"
# 旧连接 c1 上挂一个慢读
req "${BASE_URL}/meters/read?unit=2&address=8&timeout=3" >/tmp/demo_old.json &
sleep 0.2
# 新连接上读快表，立即成功
req "${BASE_URL}/meters/read?unit=1&address=8&timeout=3&connection=${NEW}" | eval "$JQ"
wait
echo "--- 旧连接的慢读依然正常完成 ---"
cat /tmp/demo_old.json | eval "$JQ"
req "${BASE_URL}/connections" | eval "$JQ"

say "演示完成"
