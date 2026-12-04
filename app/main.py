"""厂务网关读表 API（FastAPI）。

核心接口
--------
GET /meters/read?unit=<表号>&address=<保持寄存器地址>&timeout=<等待时限秒>&connection=<连接号，可省>

成功::

    {"ok": true, "connection": "c1", "transaction": 3, "unit": 2,
     "address": 100, "value": 202, "elapsed_ms": 12.4}

超时::

    {"ok": false, "reason": "timeout", "connection": "c1", "transaction": 3,
     "unit": 2, "address": 100, "elapsed_ms": 500.1}
"""

from __future__ import annotations

import contextlib
import os
import time

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .manager import ConnectionManager
from .modbus import (
    ConnectionDead,
    ModbusException,
    PoolExhausted,
    ReadTimeout,
)

MODBUS_HOST = os.getenv("MODBUS_HOST", "meter")
MODBUS_PORT = int(os.getenv("MODBUS_PORT", "5020"))
TID_POOL_SIZE = int(os.getenv("TID_POOL_SIZE", "8"))

manager = ConnectionManager(MODBUS_HOST, MODBUS_PORT, TID_POOL_SIZE)


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    await manager.startup()
    try:
        yield
    finally:
        await manager.shutdown()


app = FastAPI(title="Factory Modbus Gateway", version="1.0.0", lifespan=lifespan)


class ReadResponse(BaseModel):
    ok: bool
    reason: str | None = None
    connection: str
    transaction: int | None = Field(
        default=None, description="Modbus MBAP 事务号；池耗尽未发出时为 null"
    )
    unit: int
    address: int
    value: int | None = None
    elapsed_ms: float


class NewConnection(BaseModel):
    host: str
    port: int = Field(ge=1, le=65535)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "default_connection": manager.default_name()}


@app.get("/meters/read", response_model=ReadResponse)
async def read_meter(
    unit: int = Query(ge=0, le=255, description="表号 / Modbus 单元号"),
    address: int = Query(ge=0, le=65535, description="单个保持寄存器地址"),
    timeout: float = Query(gt=0, le=60, description="等待时限（秒）"),
    connection: str | None = Query(default=None, description="连接号，缺省用默认连接"),
) -> ReadResponse:
    started = time.monotonic()
    try:
        conn = manager.get(connection)
    except KeyError:
        raise HTTPException(
            status_code=404, detail=f"unknown connection: {connection!r}"
        )
    except ConnectionDead as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    try:
        tid, value, _ = await conn.read_holding_register(unit, address, timeout)
    except ReadTimeout as exc:
        # 超时仍是正常业务响应：200 + ok=false，事务号回带给调用方对账
        return ReadResponse(
            ok=False,
            reason="timeout",
            connection=conn.name,
            transaction=exc.tid,
            unit=unit,
            address=address,
            elapsed_ms=(time.monotonic() - started) * 1000,
        )
    except PoolExhausted as exc:
        # 事务号池在时限内拿不到号：请求根本没发出去
        raise HTTPException(status_code=503, detail=str(exc))
    except ModbusException as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    except ConnectionDead as exc:
        raise HTTPException(status_code=503, detail=str(exc))

    return ReadResponse(
        ok=True,
        connection=conn.name,
        transaction=tid,
        unit=unit,
        address=address,
        value=value,
        elapsed_ms=(time.monotonic() - started) * 1000,
    )


@app.post("/connections", status_code=201)
async def create_connection(body: NewConnection) -> dict:
    """新开一条连接；旧连接上尚未超时的读表继续在旧连接上等待，互不干扰。"""
    name = await manager.open_connection(body.host, body.port)
    return {"connection": name, "host": body.host, "port": body.port}


@app.get("/connections")
async def list_connections() -> dict:
    return {
        "default": manager.default_name(),
        "connections": manager.list_connections(),
    }


@app.get("/connections/{name}/stats")
async def connection_stats(name: str) -> dict:
    try:
        # 断线后连接仍可按旧连接号查询；这里不能用 manager.get()（它拒收死连接）
        conn = manager.lookup(name)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"unknown connection: {name!r}")
    return {
        "connection": name,
        "stats": conn.stats().__dict__,
        "graveyard": conn.graveyard(),
    }
