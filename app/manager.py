"""Modbus 连接管理器：维护多条命名连接，互不影响。"""

from __future__ import annotations

import asyncio

from .modbus import ConnectionDead, ModbusConnection


class ConnectionManager:
    def __init__(self, default_host: str, default_port: int, tid_pool_size: int):
        self._default_host = default_host
        self._default_port = default_port
        self._tid_pool_size = tid_pool_size
        self._connections: dict[str, ModbusConnection] = {}
        self._seq = 0
        self._lock = asyncio.Lock()
        self._default_name: str | None = None

    async def startup(self) -> None:
        name = await self.open_connection(self._default_host, self._default_port)
        self._default_name = name

    async def shutdown(self) -> None:
        for conn in list(self._connections.values()):
            await conn.close()
        self._connections.clear()

    async def open_connection(self, host: str, port: int) -> str:
        async with self._lock:
            self._seq += 1
            name = f"c{self._seq}"
            conn = ModbusConnection(
                name=name, host=host, port=port, tid_pool_size=self._tid_pool_size
            )
            await conn.start()
            self._connections[name] = conn
            return name

    def get(self, name: str | None = None) -> ModbusConnection:
        conn = self.lookup(name)
        if conn.dead or not conn.alive:
            raise ConnectionDead(f"connection '{conn.name}' is not alive")
        return conn

    def lookup(self, name: str | None = None) -> ModbusConnection:
        """按名字取连接（含已断开的），不存在时报 KeyError。

        已断开的连接仍保留在表里，以便按旧连接号查询断线时的累计统计。
        """
        target = name or self._default_name
        if target is None or target not in self._connections:
            raise KeyError(target or "<none>")
        return self._connections[target]

    def default_name(self) -> str | None:
        return self._default_name

    def list_connections(self) -> list[dict]:
        return [
            {
                "name": name,
                "host": conn.host,
                "port": conn.port,
                "alive": conn.alive,
                "stats": conn.stats().__dict__,
            }
            for name, conn in sorted(self._connections.items())
        ]

    async def close_connection(self, name: str) -> None:
        conn = self._connections.pop(name)
        await conn.close()
