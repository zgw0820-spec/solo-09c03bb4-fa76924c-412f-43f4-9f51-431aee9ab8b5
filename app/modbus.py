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


class _TidPool:
    """有界事务号池。

    与裸 ``asyncio.Queue`` 的区别：连接断开时可一次性让所有“等号”的请求
    收到 ``ConnectionDead``，而不是让它们睡到自己的截止时间；断开后
    ``release`` 变成空操作，不会再往池里塞号（避免归还撞满/重复计数）。
    """

    def __init__(self, size: int) -> None:
        self._size = size
        self._free: list[int] = list(range(1, size + 1))
        self._waiters: list[asyncio.Future[int]] = []
        self._dead: ConnectionDead | None = None

    @property
    def available(self) -> int:
        # 连接已死：池内虽有号也不可再分配
        return 0 if self._dead is not None else len(self._free)

    async def acquire(self, deadline: float) -> int:
        if self._dead is not None:
            raise ConnectionDead(str(self._dead))
        if self._free:
            # 先看空闲队列：临近截止时间也仍可立刻拿到现成的号
            return self._free.pop()
        waiter: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self._waiters.append(waiter)
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            return await asyncio.wait_for(waiter, timeout=remaining)
        except TimeoutError:
            raise PoolExhausted(
                f"transaction id pool ({self._size}) exhausted before deadline"
            )
        finally:
            try:
                self._waiters.remove(waiter)
            except ValueError:
                pass

    def release(self, tid: int) -> None:
        if self._dead is not None:
            return
        # 优先直接交给排队的请求，避免“刚放回又被别人抢走”
        while self._waiters:
            waiter = self._waiters.pop(0)
            if not waiter.done():
                waiter.set_result(tid)
                return
        self._free.append(tid)

    def mark_dead(self, exc: ConnectionDead) -> None:
        if self._dead is not None:
            return
        self._dead = exc
        self._free.clear()
        waiters, self._waiters = self._waiters, []
        for waiter in waiters:
            if not waiter.done():
                waiter.set_exception(ConnectionDead(str(exc)))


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

        # 连接断开后，清理动作（失败在途请求、归还 TID、关 socket）只做一次，
        # reader 收包失败和外部 close() 都可能触发，用该异常去重。
        self._terminal: ConnectionDead | None = None

        # 空闲事务号池；Modbus TID 取值 1..65535（0 保留，避免歧义）
        self._free_tids = _TidPool(tid_pool_size)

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
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        self._alive = True
        self._read_task = asyncio.create_task(
            self._read_loop(), name=f"modbus-reader[{self.name}]"
        )

    @property
    def alive(self) -> bool:
        return self._alive

    @property
    def dead(self) -> bool:
        """连接是否已终结（不再接受新请求，统计仍可按名字查询）。"""
        return self._terminal is not None

    async def close(self) -> None:
        """关闭连接：失败所有在途请求，停止 reader。不影响其他连接。"""
        if self._terminal is not None and self._read_task is None:
            return
        exc = self._mark_dead(f"connection '{self.name}' closed")
        self._close_writer()
        if self._read_task is not None:
            task = self._read_task
            self._read_task = None
            if task is not asyncio.current_task():
                task.cancel()
            try:
                await task
            except (asyncio.CancelledError, OSError, RuntimeError, ConnectionDead):
                # reader 被取消或收包已断，均属关闭预期内
                pass
        self._fail_all_pending(exc)

    def _mark_dead(self, reason: str) -> ConnectionDead:
        """标记连接终结并释放 TID 池；重复调用返回同一个异常实例。"""
        if self._terminal is None:
            self._terminal = ConnectionDead(str(reason))
            self._alive = False
            self._free_tids.mark_dead(self._terminal)
        return self._terminal

    async def reconnect(self) -> None:
        await self.close()
        # 旧池已随断线终结，重连时换一个全新的池
        self._terminal = None
        self._free_tids = _TidPool(self.tid_pool_size)
        await self.start()

    def _fail_all_pending(self, exc: BaseException) -> None:
        pending = self._pending
        self._pending = {}
        for item in pending.values():
            if not item.future.done():
                item.future.set_exception(exc)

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
            # 对端 EOF（readexactly 抛 IncompleteReadError）或 socket 报错：
            # 即便从未读到一次完整回包，也要终结连接、失败在途请求、关本地
            # socket、让等号的请求立刻报错，不必等到各自超时。
            await self._handle_connection_lost()
        finally:
            # 退出循环（正常/异常都一样）后确保本地 socket 被关闭
            self._close_writer()

    async def _handle_connection_lost(self) -> None:
        exc = self._mark_dead(f"connection '{self.name}' lost")
        self._close_writer()
        self._fail_all_pending(exc)
        # 有 reader 待 await 时取消掉自己（close() 从外部调用时会走别的路径）
        task = self._read_task
        self._read_task = None
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()

    def _close_writer(self) -> None:
        writer, self._writer = self._writer, None
        if writer is not None:
            try:
                writer.close()
            except (OSError, RuntimeError):
                pass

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

    def _note_stray(
        self, tid: int, unit: int, pdu: bytes, detail: str = "late frame"
    ) -> None:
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
        if self._terminal is not None or not self._alive:
            raise ConnectionDead(f"connection '{self.name}' is not alive")

        deadline = time.monotonic() + timeout
        tid = await self._acquire_tid(deadline)
        future: asyncio.Future[tuple[int, bytes]] = (
            asyncio.get_running_loop().create_future()
        )
        self._pending[tid] = _Pending(
            unit=unit, future=future, created_at=time.monotonic()
        )

        frame = self._build_read_request(tid, unit, address)
        try:
            async with self._write_lock:
                writer = self._writer
                if writer is None or self._terminal is not None:
                    raise ConnectionDead(f"connection '{self.name}' is not alive")
                writer.write(frame)
                await writer.drain()
        except ConnectionDead:
            self._pending.pop(tid, None)
            self._free_tids.release(tid)
            raise
        except (ConnectionError, OSError) as exc:
            self._pending.pop(tid, None)
            self._free_tids.release(tid)
            # 写失败即连接不可用：一并终止连接，让其他在途/等号请求尽快失败
            dead = self._mark_dead(f"connection '{self.name}' lost on write: {exc}")
            self._close_writer()
            self._fail_all_pending(dead)
            raise dead from exc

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
            self._free_tids.release(tid)
            raise ReadTimeout(
                f"no response within {timeout}s (unit={unit}, addr={address})",
                tid=tid,
            )
        except ModbusError:
            self._free_tids.release(tid)
            raise
        except Exception as exc:  # 连接被 reader 判死等
            self._pending.pop(tid, None)
            self._free_tids.release(tid)
            if isinstance(exc, ConnectionDead):
                raise
            raise ModbusError(str(exc)) from exc

        # 正常回包：归还 TID，解析 PDU
        self._free_tids.release(tid)
        value = self._parse_read_response(pdu)
        return tid, value, unit

    async def _acquire_tid(self, deadline: float) -> int:
        return await self._free_tids.acquire(deadline)

    @staticmethod
    def _build_read_request(tid: int, unit: int, address: int) -> bytes:
        # MBAP: TID(2) 协议(2)=0 长度(2)=6 unit(1)；PDU: 功能码(1) 地址(2) 数量(2)=1
        pdu = (
            bytes([FC_READ_HOLDING])
            + address.to_bytes(2, "big")
            + (1).to_bytes(2, "big")
        )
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
            tids_available=self._free_tids.available,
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
