"""关键行为测试：乱序、超时、迟到回包、TID 池、换连接、断线清理、HTTP 层。"""

from __future__ import annotations

import asyncio
import os
import socket

import pytest

# 让测试可以不依赖安装路径直接导入
from app.modbus import (
    ConnectionDead,
    ModbusConnection,
    PoolExhausted,
    ReadTimeout,
)
from sample.meter_server import MeterServer, register_value

pytestmark = pytest.mark.asyncio(loop_scope="function")


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture
async def meter():
    port = _free_port()
    server = MeterServer("127.0.0.1", port)
    await server.start()
    try:
        yield port
    finally:
        assert server.server is not None
        server.server.close()
        await server.server.wait_closed()


async def _conn(port: int, pool: int) -> ModbusConnection:
    conn = ModbusConnection("test", "127.0.0.1", port, tid_pool_size=pool)
    await conn.start()
    return conn


# --------------------------------------------------------------------- #
# 1. 一条连接并发读多只表：慢表不挡快表，且乱序回包按 TID 正确配对
# --------------------------------------------------------------------- #
async def test_concurrent_out_of_order_slow_does_not_block_fast(meter):
    conn = await _conn(meter, pool=8)
    try:

        async def read(unit: int, address: int = 100):
            return await conn.read_holding_register(unit, address, timeout=5.0)

        # 同时发起：慢表 2（800ms）+ 快表 1（50ms）+ 中速表 3（300ms）
        t0 = asyncio.get_event_loop().time()
        results = await asyncio.gather(
            read(2),
            read(1),
            read(3),
        )
        elapsed = asyncio.get_event_loop().time() - t0

        tids = [r[0] for r in results]
        values = [r[1] for r in results]
        # 三个请求拿到不同事务号
        assert len(set(tids)) == 3
        # 每个结果按自己的单元号正确配对，没有串号
        assert values == [
            register_value(2, 100),
            register_value(1, 100),
            register_value(3, 100),
        ]
        # 快表没有被慢表挡住：总耗时接近最慢的一只，而不是累加
        assert elapsed < 1.3
        # 回包顺序与请求顺序不同（快表先回），stats 里没有流浪包
        stats = conn.stats()
        assert stats.stray_frames == 0
        assert stats.pending == 0
    finally:
        await conn.close()


# --------------------------------------------------------------------- #
# 2. 超时返回 ReadTimeout 且带回事务号；TID 立刻回收可复用
# --------------------------------------------------------------------- #
async def test_timeout_returns_tid_and_recycles(meter):
    conn = await _conn(meter, pool=2)
    try:
        # 9 号是黑表，永不回
        with pytest.raises(ReadTimeout) as ei:
            await conn.read_holding_register(9, 10, timeout=0.4)
        tid = ei.value.tid
        assert 1 <= tid <= 2
        stats = conn.stats()
        assert stats.timeouts == 1
        # 超时后 TID 立即回池：可用号恢复满
        assert stats.tids_available == 2
        # 墓碑已登记，用于识别迟到回包
        assert any(g["tid"] == tid for g in conn.graveyard())

        # 立刻用同一连接读快表，应立即成功，且能复用刚才的 TID
        reused_tid, value, unit = await conn.read_holding_register(1, 10, timeout=2.0)
        assert unit == 1
        assert value == register_value(1, 10)
        assert reused_tid in (1, 2)
    finally:
        await conn.close()


# --------------------------------------------------------------------- #
# 3. 迟到回包不能算到新请求上：同一表同一地址也不行
# --------------------------------------------------------------------- #
async def test_late_frame_after_timeout_is_dropped(meter, monkeypatch):
    # 让 9 号黑表改为“迟到回包”模式：超时 0.4s，回包在 1.0s 到
    monkeypatch.setattr("sample.meter_server.BLACK_UNIT", 9)
    import sample.meter_server as ms

    monkeypatch.setattr(ms, "BLACK_REPLY_AFTER_MS", 1000)

    conn = await _conn(meter, pool=2)
    try:
        with pytest.raises(ReadTimeout):
            await conn.read_holding_register(9, 42, timeout=0.4)

        # 新请求：同一只表、同一地址。必须独立等自己的回包，
        # 不能被前一个请求的迟到回包“喂”成功。
        with pytest.raises(ReadTimeout):
            await conn.read_holding_register(9, 42, timeout=0.4)

        # 等迟到回包真正到达
        await asyncio.sleep(1.2)
        stats = conn.stats()
        # 两个迟到回包都被识别为流浪帧并丢弃，没有任何请求被错误满足
        assert stats.stray_frames == 2
        assert stats.pending == 0
    finally:
        await conn.close()


# --------------------------------------------------------------------- #
# 4. 事务号池用尽：新请求不等迟到回包，到点报池耗尽；有号后恢复
# --------------------------------------------------------------------- #
async def test_pool_exhaustion_does_not_wait_for_late_frames(meter):
    conn = await _conn(meter, pool=2)
    try:

        async def slow_read():
            return await conn.read_holding_register(2, 5, timeout=3.0)  # 800ms

        async def black_read():
            with pytest.raises(ReadTimeout):
                await conn.read_holding_register(9, 5, timeout=0.6)

        # 先占满 2 个 TID
        t1 = asyncio.create_task(slow_read())
        t2 = asyncio.create_task(black_read())
        await asyncio.sleep(0.15)
        assert conn.stats().tids_available == 0

        # 第三个请求拿不到号。注意黑表超时后号会回收，给它 0.3s 窗口：
        # 在黑表超时(0.6s)之前应抛 PoolExhausted，而不是傻等
        with pytest.raises(PoolExhausted):
            await conn.read_holding_register(1, 5, timeout=0.3)

        # 黑表 0.6s 超时 -> TID 立即回池，无需等任何迟到回包
        await t2
        assert conn.stats().tids_available == 1

        # 有号了，新请求立刻可发且成功
        _tid, value, _ = await conn.read_holding_register(1, 5, timeout=2.0)
        assert value == register_value(1, 5)

        await t1
        assert conn.stats().pending == 0
    finally:
        await conn.close()


# --------------------------------------------------------------------- #
# 5. 换连接不影响旧连接上还没超时的读表
# --------------------------------------------------------------------- #
async def test_new_connection_does_not_interrupt_old_pending(meter):
    old = await _conn(meter, pool=4)
    new = await _conn(meter, pool=4)
    try:
        # 旧连接上发起一个慢读（800ms）
        slow = asyncio.create_task(old.read_holding_register(2, 7, timeout=3.0))
        await asyncio.sleep(0.1)
        # 新连接独立工作：快读立即成功
        _tid, value, _ = await new.read_holding_register(1, 7, timeout=2.0)
        assert value == register_value(1, 7)

        # 关掉新连接，旧连接的慢读仍应正常完成
        await new.close()
        _old_tid, old_value, _ = await slow
        assert old_value == register_value(2, 7)
        assert old.alive is True

        # 反向：关掉旧连接只影响旧连接自身
        old_slow = asyncio.create_task(old.read_holding_register(2, 7, timeout=3.0))
        await old.close()
        with pytest.raises(ConnectionDead):
            await old_slow
    finally:
        if old.alive:
            await old.close()


# --------------------------------------------------------------------- #
# 6. HTTP 层：成功与超时响应都带连接号和事务号
#
# 注意：不能用 fastapi.testclient.TestClient —— 它在另一个线程的独立事件
# 循环里跑 ASGI 应用，而本进程的 asyncio 同步原语（Queue/Future）不能跨
# 循环使用。真实部署（单进程 uvicorn）不存在该问题；这里用 httpx 的
# ASGITransport 让应用与电表服务共享同一个事件循环。
# --------------------------------------------------------------------- #
async def test_http_endpoints(meter):
    import httpx

    os.environ["MODBUS_HOST"] = "127.0.0.1"
    os.environ["MODBUS_PORT"] = str(meter)
    os.environ["TID_POOL_SIZE"] = "3"

    from app.main import app

    # ASGITransport 不自动执行 lifespan，手动包一层触发 startup/shutdown
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gw"
        ) as client,
    ):
        # 健康检查 + 默认连接
        h = (await client.get("/health")).json()
        default_conn = h["default_connection"]
        assert default_conn

        # 快表成功
        r = (
            await client.get(
                "/meters/read",
                params={"unit": 1, "address": 100, "timeout": 2},
            )
        ).json()
        assert r["ok"] is True
        assert r["connection"] == default_conn
        assert isinstance(r["transaction"], int)
        assert r["value"] == register_value(1, 100)

        # 黑表超时：ok=false，reason=timeout，事务号仍回带
        r = (
            await client.get(
                "/meters/read",
                params={"unit": 9, "address": 100, "timeout": 0.4},
            )
        ).json()
        assert r["ok"] is False
        assert r["reason"] == "timeout"
        assert r["connection"] == default_conn
        assert isinstance(r["transaction"], int)

        # 新开一条连接，列表里应出现两条
        created = (
            await client.post("/connections", json={"host": "127.0.0.1", "port": meter})
        ).json()
        second = created["connection"]
        assert second != default_conn
        conns = (await client.get("/connections")).json()["connections"]
        assert {c["name"] for c in conns} == {default_conn, second}

        # 指定新连接读表，返回的连接号正确
        r = (
            await client.get(
                "/meters/read",
                params={
                    "unit": 1,
                    "address": 0,
                    "timeout": 2,
                    "connection": second,
                },
            )
        ).json()
        assert r["ok"] is True
        assert r["connection"] == second
        assert r["value"] == register_value(1, 0)

        # stats 能看到超时/流浪计数
        stats = (await client.get(f"/connections/{default_conn}/stats")).json()
        assert stats["stats"]["timeouts"] >= 1


# --------------------------------------------------------------------- #
# 7. 电表侧 TCP EOF：在途读表与等号请求都尽快失败，不等各自超时
#
# 电表侧主动断开已建立的 socket，模拟掉线。记录每个请求的耗时，
# 必须远小于其 timeout（这里 30s 的时限不能真的等 30s）。
# --------------------------------------------------------------------- #
async def test_disconnect_fails_pending_and_waiting_fast(meter, monkeypatch):
    conn = await _conn(meter, pool=2)
    try:
        # 2 号慢表 800ms；占满 2 个 TID 的在途读
        running = [
            asyncio.create_task(conn.read_holding_register(2, 3, timeout=30)),
            asyncio.create_task(conn.read_holding_register(2, 4, timeout=30)),
        ]
        await asyncio.sleep(0.1)
        assert conn.stats().pending == 2

        # 第 3 个请求无号可拿，排进等号队列（timeout=30，绝不能真等 30s）
        waiting = asyncio.create_task(conn.read_holding_register(1, 5, timeout=30))
        await asyncio.sleep(0.05)
        assert conn.stats().tids_available == 0

        # 断开：reader 收到 EOF（对端关闭）→ 连接终结
        t0 = asyncio.get_event_loop().time()
        assert conn._writer is not None
        conn._writer.transport.abort()  # 本端 socket 立即断，reader 读到 EOF/报错
        results = await asyncio.gather(*running, waiting, return_exceptions=True)
        elapsed = asyncio.get_event_loop().time() - t0

        assert elapsed < 1.0, f"断线后仍等了 {elapsed:.2f}s"
        assert all(isinstance(r, ConnectionDead) for r in results), results
        assert conn.alive is False
        stats = conn.stats()
        assert stats.pending == 0
        assert stats.tids_available == 0
    finally:
        await conn.close()


# --------------------------------------------------------------------- #
# 8. 断线清理：按旧连接号仍能查累计统计；新连接照常读表
# --------------------------------------------------------------------- #
async def test_old_connection_stats_and_new_connection_still_works(meter):
    old = await _conn(meter, pool=2)
    try:
        # 先成功读一次，留下 frames_received 等累计统计
        await old.read_holding_register(1, 6, timeout=2.0)
        ok_stats = old.stats()
        assert ok_stats.frames_received == 1

        # 挂一个在途慢读后断开
        running = asyncio.create_task(old.read_holding_register(2, 6, timeout=30))
        await asyncio.sleep(0.1)
        old._writer.transport.abort()
        with pytest.raises(ConnectionDead):
            await running

        # 旧连接的累计统计仍在：成功那次回包被计入，但现在不可用
        stats = old.stats()
        assert stats.frames_received == ok_stats.frames_received
        assert stats.alive is False
        assert stats.pending == 0
        assert stats.tids_available == 0

        # 新连接独立的池和 socket，照常读表
        new = await _conn(meter, pool=2)
        try:
            _tid, value, _unit = await new.read_holding_register(1, 6, timeout=2.0)
            assert value == register_value(1, 6)
            assert new.stats().tids_available == 2
        finally:
            await new.close()
    finally:
        await old.close()


# --------------------------------------------------------------------- #
# 9. HTTP 层断线：列表/单条 stats 显示不可用，读表 503，不出现 500
# --------------------------------------------------------------------- #
async def test_http_disconnect_stats_and_read(meter):
    import importlib

    import httpx

    os.environ["MODBUS_HOST"] = "127.0.0.1"
    os.environ["MODBUS_PORT"] = str(meter)
    os.environ["TID_POOL_SIZE"] = "2"

    # app.main 的 module 级 manager 在首次导入时就按当时的环境变量建好，
    # 前面的 HTTP 用例已导入过；这里重新加载，确保连到本用例的电表端口。
    import app.main as main_mod

    importlib.reload(main_mod)
    app = main_mod.app

    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gw"
        ) as client,
    ):
        h = (await client.get("/health")).json()
        name = h["default_connection"]
        # 成功读一次，留下累计统计
        r = (
            await client.get(
                "/meters/read", params={"unit": 1, "address": 9, "timeout": 2}
            )
        ).json()
        assert r["ok"] is True

        conn = main_mod.manager.lookup(name)
        # 挂一个长超时在途读 + 一个等号请求，然后断线
        running = asyncio.create_task(conn.read_holding_register(2, 9, timeout=30))
        await asyncio.sleep(0.1)
        waiting = asyncio.create_task(conn.read_holding_register(1, 9, timeout=30))
        await asyncio.sleep(0.05)
        conn._writer.transport.abort()
        t0 = asyncio.get_event_loop().time()
        results = await asyncio.gather(running, waiting, return_exceptions=True)
        assert asyncio.get_event_loop().time() - t0 < 1.0
        assert all(isinstance(x, ConnectionDead) for x in results)

        # 单条统计按旧连接号可查，200 且显示不可用、无在途、无可用号
        resp = await client.get(f"/connections/{name}/stats")
        assert resp.status_code == 200
        body = resp.json()
        assert body["stats"]["alive"] is False
        assert body["stats"]["pending"] == 0
        assert body["stats"]["tids_available"] == 0
        assert body["stats"]["frames_received"] >= 1

        # 连接列表同样显示该连接不可用
        conns = (await client.get("/connections")).json()["connections"]
        listed = next(c for c in conns if c["name"] == name)
        assert listed["alive"] is False
        assert listed["stats"]["alive"] is False
        assert listed["stats"]["pending"] == 0
        assert listed["stats"]["tids_available"] == 0

        # 用旧连接号读表：503 连接不可用，而不是 500
        resp = await client.get(
            "/meters/read",
            params={"unit": 1, "address": 9, "timeout": 1, "connection": name},
        )
        assert resp.status_code == 503

        # 新开连接照常读表
        created = (
            await client.post("/connections", json={"host": "127.0.0.1", "port": meter})
        ).json()
        r = (
            await client.get(
                "/meters/read",
                params={
                    "unit": 1,
                    "address": 9,
                    "timeout": 2,
                    "connection": created["connection"],
                },
            )
        ).json()
        assert r["ok"] is True


# --------------------------------------------------------------------- #
# 10. 电表控制口主动断开已建连接（演示脚本走的真实路径）
# --------------------------------------------------------------------- #
async def test_meter_control_disconnect_all(meter):
    port = _free_port()
    server = MeterServer("127.0.0.1", port)
    await server.start(control_port=_free_port())
    assert server.control_server is not None
    control_port = server.control_server.sockets[0].getsockname()[1]
    conn = await _conn(port, pool=2)
    try:
        await conn.read_holding_register(1, 11, timeout=2.0)
        assert conn.alive is True

        slow = asyncio.create_task(conn.read_holding_register(2, 11, timeout=30))
        await asyncio.sleep(0.1)

        reader, writer = await asyncio.open_connection("127.0.0.1", control_port)
        writer.write(b"POST /disconnect-all HTTP/1.1\r\nHost: x\r\n\r\n")
        await writer.drain()
        response = await reader.read()
        writer.close()
        assert b"200 OK" in response
        assert b'"disconnected": 1' in response

        # 网关侧收到 EOF：在途慢读立刻失败，连接不可用
        with pytest.raises(ConnectionDead):
            await slow
        assert conn.alive is False
        stats = conn.stats()
        assert stats.pending == 0
        assert stats.tids_available == 0
        assert stats.frames_received == 1
    finally:
        await conn.close()
        server.control_server.close()
        await server.control_server.wait_closed()
        server.server.close()
        await server.server.wait_closed()
