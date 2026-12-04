# 厂务 Modbus TCP 读表网关

一条 Modbus TCP 连接上并发读多只电表的 FastAPI 网关。慢表不挡快表，回包按
MBAP 事务号（TID）乱序分发；请求超时后事务号立即回收，迟到回包绝不冒名
算到新请求上；支持多连接，换连接不影响旧连接上还在等待的读表。

## 目录结构

```
app/
  modbus.py     # Modbus TCP 连接：TID 池、reader 收包循环、乱序分发、超时与墓碑、断线清理
  manager.py    # 多连接管理器（命名连接、默认连接、独立生命周期）
  main.py       # FastAPI 路由与响应模型
sample/
  meter_server.py  # 样例电表：真实 TCP、功能码 03、按单元号变速、刻意乱序回包、黑表、
                   # 可选控制口主动断开连接（模拟掉线）
tests/
  test_gateway.py  # 10 个关键行为测试（pytest）
scripts/
  demo.sh           # 正常并发/超时/池耗尽/换连接演示（compose / 本地 venv 两用）
  disconnect-demo.sh # 掉线清理演示：断开 -> 旧连接统计可查 -> 新连接照常读表
  dev-up.sh         # 无 Docker 时本地后台启动
  dev-down.sh       # 停止本地进程
docker-compose.yml
Dockerfile
requirements.txt
```

## API

### `GET /meters/read`

| 参数 | 含义 | 范围 |
| --- | --- | --- |
| `unit` | 表号 / Modbus 单元号 | 0..255 |
| `address` | 单个保持寄存器地址 | 0..65535 |
| `timeout` | 等待时限（秒） | 0 < timeout ≤ 60 |
| `connection` | 连接号，可省，缺省用默认连接 | 已存在的连接名 |

成功响应（功能码 03，真实 TCP）：

```json
{"ok": true, "reason": null, "connection": "c1", "transaction": 3,
 "unit": 1, "address": 100, "value": 301, "elapsed_ms": 50.6}
```

超时响应（HTTP 200，业务级失败，事务号回带便于对账）：

```json
{"ok": false, "reason": "timeout", "connection": "c1", "transaction": 1,
 "unit": 9, "address": 42, "value": null, "elapsed_ms": 500.3}
```

其他错误：参数非法 `422`；事务号池在时限内拿不到号 `503`；
连接断开 `503`；对端回 Modbus 异常码 `502`；连接号不存在 `404`。

### 其他端点

- `GET /health`：健康检查与默认连接号
- `POST /connections`：body `{"host": "...", "port": 5020}`，新开一条连接
- `GET /connections`：列出所有连接与实时统计
- `GET /connections/{name}/stats`：单连接统计 + 超时墓碑（graveyard）记录；
  连接断开后仍可按**旧连接号**查询断线时的累计统计（`alive=false`、
  `pending=0`、`tids_available=0`），不会报 500

## 关键机制

### 1. 一条连接并发 + 乱序分发（慢表不挡快表）

每条 `ModbusConnection` 持有一个 TCP socket、一个后台 reader 任务和一个
有界 **TID 池**。请求从池中取事务号，把自己的 `Future` 登记到
`_pending[tid]` 后立即返回事件循环；reader 持续收包，按 MBAP 头里的 TID
查 `_pending` 分发。谁的回包先到就先唤醒谁，与请求顺序无关，慢表不会
排在快表前面。写 socket 有锁，保证帧不会交错。

### 2. 超时即回收 TID，不等迟到回包

`wait_for` 超时后：从 `_pending` 移除 → 在 `graveyard` 留一条带 TTL 的
墓碑 → **TID 立即放回空闲队列**。新请求拿号只看空闲队列，从不等待
迟到回包。

### 3. 迟到回包不能算到新请求上

reader 收到任何帧，先查 `_pending`：

- 命中且单元号一致 → 唤醒对应请求；
- **查无在途请求 → 判流浪帧（stray frame）丢弃并计数**，绝不按 TID
  猜给别的请求；
- TID 命中但单元号不符 → 同样按流浪帧处理，原请求继续等。

已用单元测试和池大小为 1 的极端场景实测：请求 A 超时后，请求 B 复用
同一个 TID 读另一只表成功；A 的迟到回包（同 TID）到达时 B 已完成，
该帧进入 `stray_frames` 统计而不是被任何请求消费。即使 A、B 读的是
同一只表同一地址，B 也必须独立等自己的回包（见测试
`test_late_frame_after_timeout_is_dropped`）。

> 协议层面的固有歧义：Modbus TCP 的关联键只有 16 位 TID。若 TID 已被
> 复用、新请求仍在途，且旧请求的迟到帧恰好在新请求自己的回包之前到达，
> 协议本身无法区分这两个帧。生产环境应使用较大的 TID 池（本服务默认
> 8，可经 `TID_POOL_SIZE` 调到 64+）并配合调用方超时，把碰撞窗口压到
> 可忽略；演示用小池（3 或 1）刻意放大回收/复用过程。

### 4. 多连接互不影响

每个连接对象独立持有 socket、reader、写锁、TID 池和统计表。
`POST /connections` 新开连接，旧连接上尚未超时的 `Future` 仍由旧连接的
reader 等待；关闭一条连接只失败它自己的在途请求。

### 5. 掉线清理（对端 TCP EOF）

reader 的 `readexactly` 遇到 EOF（`IncompleteReadError`）或 socket 报错时，
**即使一个完整回包都没读到**，也立即执行一次性的终结清理：

- 把连接标记为终结（`_terminal`，重复触发只做一次）；
- 失败 `_pending` 中所有在途请求（`ConnectionDead`）——已发出的读表
  立刻结束，不必等到自己的 timeout；
- 让所有还在等事务号的请求收到 `ConnectionDead` 并退出等号队列——
  `_TidPool.mark_dead()` 一次性唤醒全部 waiter；
- 关闭本地 `StreamWriter`（socket），`tids_available` 归 0；
- reader 任务自行退出，不再占用事件循环。

`write`/`drain` 报错时同样走终结清理。断线后的连接仍保留在管理器表里，
因此 `GET /connections` 与 `GET /connections/{旧连接号}/stats` 都能看到
它的累计统计（`alive=false`、`pending=0`、`tids_available=0`）；用旧连接号
读表返回 `503` 而不是 `500`。其他连接对象完全不受影响。

## 用 Docker Compose 运行

```bash
docker compose up -d --build
./scripts/demo.sh              # 正常场景
./scripts/disconnect-demo.sh   # 掉线清理场景
```

compose 内 `TID_POOL_SIZE=3`（刻意缩小事务号池）。样例电表：

| 单元号 | 延迟 | 说明 |
| --- | --- | --- |
| 1 | 50 ms | 快表 |
| 2 | 800 ms | 慢表 |
| 3 | 300 ms | 中速表 |
| 9 | 不回 / 可配迟到 | 黑表，用于超时与迟到回包演示 |

演示“迟到回包被丢弃”时，让黑表延迟 2 秒回包：

```bash
BLACK_REPLY_AFTER_MS=2000 docker compose up -d meter
./scripts/demo.sh   # 第 3 步可看到 stray_frames 增加
```

## 无 Docker 的本地运行（venv）

```bash
python3 -m venv --without-pip .venv        # 若无 pip，先 bootstrap
.venv/bin/python get-pip.py                # 仅首次
.venv/bin/python -m pip install -r requirements-dev.txt
cp .env.example .env
./scripts/dev-up.sh
BASE_URL=http://127.0.0.1:8000 METER_HOST=127.0.0.1 ./scripts/demo.sh
BASE_URL=http://127.0.0.1:8000 METER_URL=http://127.0.0.1:5021 \
  METER_HOST=127.0.0.1 ./scripts/disconnect-demo.sh
./scripts/dev-down.sh

# 自动化测试（10 个关键行为用例）
.venv/bin/python -m pytest tests/ -v
```

### 可直接运行的演示请求（TID 池已缩小为 3）

```bash
# 三只表并发（总耗时≈最慢的 800ms，而不是 50+300+800ms 累加）
curl "http://127.0.0.1:8000/meters/read?unit=2&address=100&timeout=3" &
curl "http://127.0.0.1:8000/meters/read?unit=1&address=100&timeout=3" &
curl "http://127.0.0.1:8000/meters/read?unit=3&address=100&timeout=3" &
wait

# 黑表超时，事务号回带
curl "http://127.0.0.1:8000/meters/read?unit=9&address=42&timeout=0.5"

# 池耗尽：先占满 3 个号，第 4 个请求 0.3s 内拿不到号 -> 503
for i in 1 2 3; do
  curl "http://127.0.0.1:8000/meters/read?unit=9&address=7&timeout=2" >/dev/null &
done
sleep 0.2
curl -i "http://127.0.0.1:8000/meters/read?unit=1&address=7&timeout=0.3"

# 新开连接
curl -X POST http://127.0.0.1:8000/connections \
  -H 'Content-Type: application/json' -d '{"host":"127.0.0.1","port":5020}'
```

### 掉线清理演示请求（`scripts/disconnect-demo.sh` 的等价手动版）

`docker compose` 内电表控制口为 `:5021`，可主动断开最近建立的一条连接，
模拟电表掉线（网关侧收到 TCP EOF）。

```bash
# 1) 先把默认连接断开：网关 c1 收到 EOF
curl -X POST http://127.0.0.1:5021/disconnect-latest

# 2) 连接列表：c1 alive=false，pending=0，tids_available=0
curl http://127.0.0.1:8000/connections

# 3) 按旧连接号查断线时的累计统计：HTTP 200
curl -i http://127.0.0.1:8000/connections/c1/stats

# 4) 用旧连接号读表：HTTP 503（不是 500）
curl -i "http://127.0.0.1:8000/meters/read?unit=1&address=100&timeout=1&connection=c1"

# 5) 重开一条连接，照常读表
curl -X POST http://127.0.0.1:8000/connections \
  -H 'Content-Type: application/json' -d '{"host":"meter","port":5020}'
curl "http://127.0.0.1:8000/meters/read?unit=1&address=100&timeout=2&connection=c2"
```

演示“已发出/等号请求立刻结束”：在 A 上挂 `timeout=30` 的慢读并占满池，
再排入等号请求，然后 `disconnect-latest` —— 两者都会在毫秒级返回 503，
而不是等满 30s。`scripts/disconnect-demo.sh` 会自动跑完整流程。

## 实测结果（本仓库环境，Python 3.11 + uvicorn 真实 TCP）

1. **并发乱序**：unit 2/1/3 同时发起，回包到达顺序 1(50ms) → 3(300ms)
   → 2(800ms)，三个 TID 各自正确配对，总耗时 0.81s，快表未被慢表阻挡。
2. **超时**：黑表 0.5s 返回 `ok=false, reason=timeout`，响应含
   `connection` 与 `transaction`；TID 立即回池（`tids_available` 恢复）。
3. **迟到回包**：同一只表（unit 9）同一地址（42）连发两次，均独立超时；
   2 秒后两个迟到帧到达，`stray_frames=2`、`graveyard` 留痕，没有请求
   被错误满足。池大小强制为 1 时，复用同一 TID 的新请求读数成功，
   旧请求的同 TID 迟到帧仍被丢弃。
4. **池耗尽**：3 个号占满后，第 4 个请求 0.3s 内返回
   `503 transaction id pool (3) exhausted before deadline`；黑表超时
   后号立即回收，新请求无需等迟到包即成功。
5. **换连接**：c1 上挂 800ms 慢读期间新建 c2 读快表立即成功，关闭 c2
   后 c1 的慢读照常完成。
6. **掉线清理**（本地真实 TCP，`scripts/disconnect-demo.sh`）：
   - 通过电表控制口断开 A：A 上 `timeout=30` 的慢读在 **0.26s** 内以
     HTTP 503 结束，而不是等满 30s；
   - 事务号池占满后排在队列里的等号请求在断线后 **0.05s** 内返回 503；
   - `GET /connections` 中 A 为 `alive=false, pending=0, tids_available=0`，
     `frames_received` 保留断线前的累计值；对照连接 B 仍 `alive=true`、
     `tids_available=3` 并照常读表；
   - `GET /connections/{A}/stats` 返回 **HTTP 200**（修复前是 500）；
   - 用旧连接号 A 读表返回 **503**（修复前在途请求会因 TID 归还撞上重置的
     满队列抛 `QueueFull`，叠成 500）；
   - 新开连接 C 照常读表。
7. **自动化测试**：`pytest` 10/10 通过（含 3 个断线清理用例和电表控制口
   用例）。

## 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `MODBUS_HOST` / `MODBUS_PORT` | `meter` / `5020` | 默认连接的电表地址 |
| `TID_POOL_SIZE` | `8` | 每条连接的事务号池大小（1..65535） |
| `METER1/2/3_DELAY_MS` | 50/800/300 | 样例表各单元延迟 |
| `BLACK_REPLY_AFTER_MS` | `0` | 9 号黑表迟到回包毫秒数，0=永不回 |
| `METER_CONTROL_PORT` | 未设置（关闭） | 样例电表控制口；compose 内为 `5021`，提供 `POST /disconnect-all` 与 `POST /disconnect-latest` |

## 未完成项 / 已知边界

- 本环境无 Docker 守护进程，`docker compose` 配置已编写并通过 YAML
  校验，但未实际构建镜像运行；端到端验证是在本地 venv 以真实 TCP
  进程完成的，容器内命令与本地一致（同一镜像两个启动命令）。
- 只实现读单个保持寄存器（功能码 03，quantity=1）；样例表顺带支持
  06 回显，网关未暴露写接口。
- 断线后**不做自动重连**，旧连接保留为不可用、可查统计；需重新
  `POST /connections`（或调用 `ModbusConnection.reconnect()`）。未做成
  按原连接号原地重连：等号请求/在途请求已按断线结束，原地换 socket 会
  让“断线”语义与统计对账变复杂，留给后续按需实现。
- 未提供“删除/遗忘旧连接”的 API：断开的连接对象会一直留在管理器表里
  （仅占少量内存），统计可长期按旧连接号查询；若连接反复掉线重建，需要
  后续加 `DELETE /connections/{name}` 或历史条数上限。
- 无鉴权/限流，定位为厂务内网服务。
- 样例电表控制口是无鉴权的演示辅助口，仅用于本地/演示，不是生产组件。
- Modbus TCP 仅靠 16 位 TID 关联请求，TID 复用与极端迟到帧的协议级
  歧义见上文“关键机制 3”的说明，靠大 TID 池 + 调用方超时缓解。
