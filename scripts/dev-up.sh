#!/usr/bin/env bash
# 无 Docker 时的本地开发启动：用 venv 后台跑样例电表 + FastAPI 网关
set -euo pipefail
cd "$(dirname "$0")/.."

# 加载本地环境变量（含缩小后的 TID_POOL_SIZE=3）；已存在的环境变量优先
if [ -f .env ]; then
  while IFS='=' read -r key value; do
    case "$key" in ''|'#'*) continue ;; esac
    export "${key}=${!key:-$value}"
  done < .env
fi
export MODBUS_HOST="${MODBUS_HOST:-127.0.0.1}"
export MODBUS_PORT="${MODBUS_PORT:-5020}"
export TID_POOL_SIZE="${TID_POOL_SIZE:-3}"
export METER_CONTROL_PORT="${METER_CONTROL_PORT:-5021}"

mkdir -p .run
.venv/bin/python -m sample.meter_server > .run/meter.log 2>&1 &
echo $! > .run/meter.pid

# 等电表端口就绪
for _ in $(seq 1 50); do
  if python3 -c "import socket;socket.create_connection(('127.0.0.1',${MODBUS_PORT}),0.2).close()" 2>/dev/null; then
    break
  fi
  sleep 0.1
done

.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000 > .run/gateway.log 2>&1 &
echo $! > .run/gateway.pid

for _ in $(seq 1 50); do
  if curl -fsS http://127.0.0.1:8000/health >/dev/null 2>&1; then
    echo "gateway ready: http://127.0.0.1:8000 (meter on :${MODBUS_PORT}, control :${METER_CONTROL_PORT}, TID_POOL_SIZE=${TID_POOL_SIZE})"
    echo "logs: .run/meter.log .run/gateway.log ; stop: ./scripts/dev-down.sh"
    exit 0
  fi
  sleep 0.1
done
echo "gateway failed to start, see .run/gateway.log" >&2
exit 1
