"""真实 Modbus TCP 连接（功能码 03），支持一条连接上的并发乱序读表。

设计要点
--------
- 一条 TCP 连接由一个后台 reader 任务持续收包，按 MBAP 事务号（TID）
  分发到各请求自己的 ``Future``，慢表回包晚不会挡住快表。
- TID 取自有界事务号池。请求超时后 TID *立即* 归还池子，新请求无需
  等待迟到回包；超时的 TID 进入“墓碑表（graveyard）”，迟到回包到达时
  按 TID 查无在途请求即判为流浪包丢弃并计数，绝不会算到复用该 TID 的
  新请求头上（见 ``_dispatch``）。
- 每条连接独立持有 socket / reader 任务 / TID 池，关闭旧连接只影响
  旧连接自身的在途请求，新连接照常收发。
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

# Modbus 常量
MBAP_SIZE = 7
PROTOCOL_MODBUS = 0
FC_READ_HOLDING = 0x03
FC_EXCEPTION_BIT = 0x80


class ModbusError(Exception):
    """Modbus 协议/连接层错误基类。"""


class ReadTimeout(ModbusError):
    """等待回包超过调用方给定的时限。"""

    def __init__(self, message: str, tid: int):
        super().__init__(message)
        self.tid = tid


class PoolExhausted(ModbusError):
    """事务号池在剩余时限内一直拿不到空闲 TID。"""


class ConnectionDead(ModbusError):
    """连接已断开或尚未建立。"""


class ModbusException(ModbusError):
    """对端返回了 Modbus 异常响应（功能码最高位置 1）。"""

    def __init__(self, exception_code: int):
        super().__init__(f"modbus exception code 0x{exception_code:02x}")
        self.exception_code = exception_code


@dataclass
class _Grave:
    """一条已超时请求留下的墓碑，用于识别/记录它的迟到回包。"""

    unit: int
    expired_at: float  # monotonic 时间
    detail: str


@dataclass
class _Pending:
    unit: int
    future: asyncio.Future[tuple[int, bytes]]
    created_at: float


@dataclass
class ConnStats:
    name: str
    alive: bool
    tid_pool_size: int
    tids_available: int
    pending: int
    graveyard_size: int
    timeouts: int
    stray_frames: int
    modbus_exceptions: int
    frames_received: int


class ModbusConnection:
    def __init__(
        self,
        name: str,
        host: str,
        port: int,
        tid_pool_size: int = 8,
        stray_ttl: float = 30.0,
        stray_max: int = 256,
    ) -> None:
        if not 1 <= tid_pool_size <= 65535:
            raise ValueError("tid_pool_size must be within 1..65535")
        self.name = name
        self.host = host
        self.port = port
        self.tid_pool_size = tid_pool_size
        self._stray_ttl = stray_ttl
        self._stray_max = stray_max

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._read_task: asyncio.Task[None] | None = None
        self._write_lock = asyncio.Lock()
        self._alive = False

        # 空闲事务号队列；Modbus TID 取值 1..65535（0 保留，避免歧义）
        self._free_tids: asyncio.Queue[int] = asyncio.Queue(maxsize=tid_pool_size)
        for tid in range(1, tid_pool_size + 1):
            self._free_tids.put_nowait(tid)

        self._pending: dict[int, _Pending] = {}
        self._graveyard: dict[int, _Grave] = {}

        self._timeouts = 0
        self._stray_frames = 0
        self._modbus_exceptions = 0
        self._frames_received = 0

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    async def start(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(
            self.host, self.port
        )
        self._alive = True
        self._read_task = asyncio.create_task(
            self._read_loop(), name=f"modbus-reader[{self.name}]"
        )

    @property
    def alive(self) -> bool:
        return self._alive

    async def close(self) -> None:
        """关闭连接：失败所有在途请求，停止 reader。不影响其他连接。"""
        if not self._alive and self._read_task is None:
            return
        self._alive = False
        if self._writer is not None:
            try:
                self._writer.close()
            except (OSError, RuntimeError):
                # 关闭路径上对端已不可达也无妨，继续清理
                pass
        if self._read_task is not None:
            self._read_task.cancel()
            try:
                await self._read_task
            except (asyncio.CancelledError, OSError, RuntimeError):
                # reader 被取消或收包已断，均属关闭预期内
                pass
            self._read_task = None
        self._fail_all_pending(ConnectionDead(f"connection '{self.name}' closed"))

    async def reconnect(self) -> None:
        await self.close()
        await self.start()

    def _fail_all_pending(self, exc: BaseException) -> None:
        pending = self._pending
        self._pending = {}
        for item in pending.values():
            if not item.future.done():
                item.future.set_exception(exc)
        # 连接死了，TID 全部重新置为空闲（墓碑保留，便于统计迟到包）
        self._free_tids = asyncio.Queue(maxsize=self.tid_pool_size)
        for tid in range(1, self.tid_pool_size + 1):
            self._free_tids.put_nowait(tid)

    # ------------------------------------------------------------------ #
    # 收包循环：按 TID 乱序分发
    # ------------------------------------------------------------------ #
    async def _read_loop(self) -> None:
        try:
            while True:
                header = await self._read_exact(MBAP_SIZE)
                tid, protocol, length, unit = self._parse_mbap(header)
                if protocol != PROTOCOL_MODBUS or length < 2:
                    # 不是合法 Modbus TCP 帧，无法信任 TID，直接丢掉继续读
                    continue
                pdu = await self._read_exact(length - 1)  # length 含 unit 字节
                self._frames_received += 1
                self._dispatch(tid, unit, pdu)
        except asyncio.CancelledError:
            raise
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            self._alive = False
            self._fail_all_pending(
                ConnectionDead(f"connection '{self.name}' lost")
            )

    async def _read_exact(self, n: int) -> bytes:
        assert self._reader is not None
        data = await self._reader.readexactly(n)
        return data

    @staticmethod
    def _parse_mbap(header: bytes) -> tuple[int, int, int, int]:
        tid = int.from_bytes(header[0:2], "big")
        protocol = int.from_bytes(header[2:4], "big")
        length = int.from_bytes(header[4:6], "big")
        unit = header[6]
        return tid, protocol, length, unit

    def _dispatch(self, tid: int, unit: int, pdu: bytes) -> None:
        item = self._pending.pop(tid, None)
        if item is None:
            # 没有在途请求持有这个 TID：要么是已超时请求的迟到回包，
            # 要么是对端乱发。绝不按 TID 猜给别的请求，直接丢弃计数。
            self._stray_frames += 1
            self._note_stray(tid, unit, pdu)
            return
        if item.unit != unit:
            # TID 撞上但单元号不符，按流浪包处理，原请求继续等它自己的包
            self._stray_frames += 1
            self._note_stray(tid, unit, pdu, detail="unit-id mismatch")
            self._pending[tid] = item
            return
        if not item.future.done():
            item.future.set_result((tid, pdu))

    def _note_stray(self, tid: int, unit: int, pdu: bytes, detail: str = "late frame") -> None:
        self._prune_graveyard()
        fc = pdu[0] if pdu else None
        record = _Grave(
            unit=unit,
            expired_at=time.monotonic() + self._stray_ttl,
            detail=f"{detail}, fc={fc}",
        )
        self._graveyard[tid] = record
        if len(self._graveyard) > self._stray_max:
            # 有界：淘汰最老的墓碑
            oldest = min(self._graveyard, key=lambda k: self._graveyard[k].expired_at)
            self._graveyard.pop(oldest, None)

    def _prune_graveyard(self) -> None:
        now = time.monotonic()
        dead = [tid for tid, g in self._graveyard.items() if g.expired_at <= now]
        for tid in dead:
            self._graveyard.pop(tid, None)

    # ------------------------------------------------------------------ #
    # 发包 / 读保持寄存器（功能码 03）
    # ------------------------------------------------------------------ #
    async def read_holding_register(
        self, unit: int, address: int, timeout: float
    ) -> tuple[int, int, int]:
        """读单个保持寄存器，返回 (tid, value, unit)。超时抛出 ReadTimeout。"""
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        if not 0 <= unit <= 255:
            raise ValueError("unit id must be within 0..255")
        if not 0 <= address <= 0xFFFF:
            raise ValueError("register address must be within 0..65535")
        if not self._alive:
            raise ConnectionDead(f"connection '{self.name}' is not alive")

        deadline = time.monotonic() + timeout
        tid = await self._acquire_tid(deadline)
        future: asyncio.Future[tuple[int, bytes]] = asyncio.get_running_loop().create_future()
        self._pending[tid] = _Pending(unit=unit, future=future, created_at=time.monotonic())

        frame = self._build_read_request(tid, unit, address)
        try:
            async with self._write_lock:
                assert self._writer is not None
                self._writer.write(frame)
                await self._writer.drain()
        except (ConnectionError, OSError) as exc:
            self._pending.pop(tid, None)
            self._free_tids.put_nowait(tid)
            self._alive = False
            raise ConnectionDead(f"write failed on '{self.name}': {exc}") from exc

        remaining = deadline - time.monotonic()
        try:
            _, pdu = await asyncio.wait_for(future, timeout=max(remaining, 0))
        except TimeoutError:
            # 关键：超时即把 TID 立刻归还池子，不等迟到回包。
            self._pending.pop(tid, None)
            self._graveyard[tid] = _Grave(
                unit=unit,
                expired_at=time.monotonic() + self._stray_ttl,
                detail=f"timed out unit={unit} addr={address}",
            )
            self._timeouts += 1
            self._free_tids.put_nowait(tid)
            raise ReadTimeout(
                f"no response within {timeout}s (unit={unit}, addr={address})",
                tid=tid,
            )
        except ModbusError:
            self._free_tids.put_nowait(tid)
            raise
        except Exception as exc:  # 连接被 reader 判死等
            self._pending.pop(tid, None)
            self._free_tids.put_nowait(tid)
            if isinstance(exc, ConnectionDead):
                raise
            raise ModbusError(str(exc)) from exc

        # 正常回包：归还 TID，解析 PDU
        self._free_tids.put_nowait(tid)
        value = self._parse_read_response(pdu)
        return tid, value, unit

    async def _acquire_tid(self, deadline: float) -> int:
        remaining = deadline - time.monotonic()
        try:
            return await asyncio.wait_for(
                self._free_tids.get(), timeout=max(remaining, 0)
            )
        except TimeoutError:
            raise PoolExhausted(
                f"transaction id pool ({self.tid_pool_size}) exhausted before deadline"
            )

    @staticmethod
    def _build_read_request(tid: int, unit: int, address: int) -> bytes:
        # MBAP: TID(2) 协议(2)=0 长度(2)=6 unit(1)；PDU: 功能码(1) 地址(2) 数量(2)=1
        pdu = bytes([FC_READ_HOLDING]) + address.to_bytes(2, "big") + (1).to_bytes(2, "big")
        mbap = (
            tid.to_bytes(2, "big")
            + PROTOCOL_MODBUS.to_bytes(2, "big")
            + (len(pdu) + 1).to_bytes(2, "big")
            + bytes([unit])
        )
        return mbap + pdu

    def _parse_read_response(self, pdu: bytes) -> int:
        fc = pdu[0]
        if fc == FC_EXCEPTION_BIT | FC_READ_HOLDING:
            self._modbus_exceptions += 1
            raise ModbusException(pdu[1])
        if fc != FC_READ_HOLDING:
            raise ModbusError(f"unexpected function code 0x{fc:02x}")
        if len(pdu) < 4 or pdu[1] != 2:
            raise ModbusError("malformed read-holding response")
        return int.from_bytes(pdu[2:4], "big")

    # ------------------------------------------------------------------ #
    def stats(self) -> ConnStats:
        self._prune_graveyard()
        return ConnStats(
            name=self.name,
            alive=self._alive,
            tid_pool_size=self.tid_pool_size,
            tids_available=self._free_tids.qsize(),
            pending=len(self._pending),
            graveyard_size=len(self._graveyard),
            timeouts=self._timeouts,
            stray_frames=self._stray_frames,
            modbus_exceptions=self._modbus_exceptions,
            frames_received=self._frames_received,
        )

    def graveyard(self) -> list[dict]:
        self._prune_graveyard()
        return [
            {"tid": tid, "unit": g.unit, "detail": g.detail}
            for tid, g in sorted(self._graveyard.items())
        ]
