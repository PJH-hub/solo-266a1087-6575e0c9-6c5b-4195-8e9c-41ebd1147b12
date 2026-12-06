"""TFTP octet 读服务（RFC 1350 子集，固定 512 字节块）。

设计要点（与需求逐条对应）：

1. 单个 UDP 套接字监听 TFTP 端口，RRQ 与后续 DATA/ACK 都走该套接字，
   按客户端地址 (ip, port) 区分传输。这样 Docker Compose 只需发布
   69/udp 一个端口，不会因每传输临时端口而在 NAT 后失效。
2. 收到 RRQ 时快照当前“选中版本”（VersionInfo + 文件路径），
   写入本次 TransferSession。之后即使管理接口切换了 active 版本，
   本传输的推进、超时重发都只读本快照对应的旧文件；新 RRQ 才取新版。
3. 严格停等：发出块 N 后只接受块 N 的 ACK 才推进；其他块号的 ACK
   （重复/迟到/乱序）一律不推进。
4. 超时重发“当前块”的同一报文（当前块负载缓存在会话内，不重复读文件）；
   重发次数达到 TFTP_MAX_RETRIES 仍无对应 ACK，则该笔记为 failed。
   会话之间完全独立，一笔失败不影响其他终端。
5. 文件大小恰为 512 整数倍时，最后一个数据块是满块；收到它的 ACK 后
   还必须发送一个 0 字节的空尾块（块号 N+1），并等待其 ACK，
   收到后才把传输记为 completed。非整数倍时，最后一个短块（<512）
   的 ACK 即代表完成。
6. 每笔暴露 acknowledged_bytes（已确认覆盖字节）、retransmissions
   （重发次数）、bytes_read_from_file（服务实际从文件 read 出的字节）。
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import struct
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import BLOCK_SIZE, Settings
from .logs import (
    STATUS_COMPLETED as ORDER_COMPLETED,
    LogOrder,
    LogOrderStore,
    StagingQuota,
)
from .registry import TransferRegistry
from .storage import VersionInfo

log = logging.getLogger("tftp")

OP_RRQ = 1
OP_WRQ = 2
OP_DATA = 3
OP_ACK = 4
OP_ERROR = 5

# TFTP ERROR 码
ERR_FILE_NOT_FOUND = 1
ERR_ACCESS_VIOLATION = 2
ERR_DISK_FULL = 3
ERR_ILLEGAL_OPERATION = 4
ERR_UNKNOWN_TID = 5
ERR_FILE_EXISTS = 6

STATUS_IN_PROGRESS = "in_progress"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"

# 会话状态机阶段
PHASE_MORE = "more"                      # 刚发出满块，后面还有数据
PHASE_SHORT_FINAL = "short_final"        # 刚发出短块（<512），其 ACK 后完成
PHASE_EMPTY_TAIL_PENDING = "empty_tail_pending"  # 最后满块已发，等其 ACK 后发空尾块
PHASE_EMPTY_TAIL_WAIT = "empty_tail_wait"        # 空尾块已发，等其 ACK 后完成


def _iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone().isoformat(timespec="milliseconds")


def build_rrq_reply_error(code: int, message: str) -> bytes:
    return struct.pack("!HH", OP_ERROR, code) + message.encode("utf-8", errors="replace") + b"\x00"


def parse_tftp_request(
    data: bytes, expected_opcode: int
) -> tuple[str, str, list[tuple[str, str]]] | None:
    """解析 RRQ(1)/WRQ(2)：opcode(2) + filename\\0 + mode\\0 + [opt\\0 val\\0 ...]。"""
    if len(data) < 4:
        return None
    opcode = struct.unpack("!H", data[:2])[0]
    if opcode != expected_opcode:
        return None
    parts = data[2:].split(b"\x00")
    # 标准请求至少有 filename、mode 两个字段，且报文以 NUL 结尾。
    if len(parts) < 3 or parts[0] == b"":
        return None
    try:
        filename = parts[0].decode("utf-8")
        mode = parts[1].decode("ascii").lower()
    except UnicodeDecodeError:
        filename = parts[0].decode("utf-8", errors="replace")
        mode = parts[1].decode("ascii", errors="replace").lower()
    options: list[tuple[str, str]] = []
    # 末尾通常有一个空串（结尾 NUL 切分所致）；选项成对出现。
    tail = parts[2:]
    if tail and tail[-1] == b"":
        tail = tail[:-1]
    for i in range(0, len(tail) - 1, 2):
        try:
            key = tail[i].decode("ascii", errors="replace")
            val = tail[i + 1].decode("ascii", errors="replace")
            options.append((key.lower(), val))
        except Exception:  # 畸形选项不影响主流程
            continue
    return filename, mode, options


def parse_rrq(data: bytes) -> tuple[str, str, list[tuple[str, str]]] | None:
    return parse_tftp_request(data, OP_RRQ)


def parse_wrq(data: bytes) -> tuple[str, str, list[tuple[str, str]]] | None:
    return parse_tftp_request(data, OP_WRQ)


class TransferSession:
    """单笔 TFTP 传输的全部状态与驱动协程。"""

    def __init__(
        self,
        *,
        transfer_id: str,
        client_addr: tuple[str, int],
        requested_name: str,
        version: VersionInfo,
        settings: Settings,
        server: "TftpServer",
    ) -> None:
        self.id = transfer_id
        self.client_addr = client_addr
        self.requested_name = requested_name
        # 关键：钉住本次传输选中的版本快照（换版不影响本会话）。
        self.version: VersionInfo = version
        self.settings = settings
        self.server = server

        self.status: str = STATUS_IN_PROGRESS
        self.error: str | None = None

        self.block_size = BLOCK_SIZE
        self.file_size = version.size

        # 当前已发出、正在等待 ACK 的块号。
        self.awaited_block = 0
        # 已被本会话接受（推进）的最高 ACK 块号。
        self.acked_block = 0
        # 已确认覆盖的文件字节数。
        self.acknowledged_bytes = 0
        # 服务通过 file.read() 实际读出的字节数（重发使用缓存报文，不重复读文件）。
        self.bytes_read_from_file = 0
        # 超时触发的重发次数。
        self.retransmissions = 0
        # 实际发出的 DATA 报文总数（含首次与重发）。
        self.data_packets_sent = 0
        self.last_retransmit_at: float | None = None

        self.started_ts = time.time()
        self.updated_ts = self.started_ts
        self.finished_ts: float | None = None

        self._phase = PHASE_MORE
        self._current_packet: bytes | None = None
        self._ack_queue: asyncio.Queue[int] = asyncio.Queue()
        self._file = None
        self._task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def cancel(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()

    def _fail(self, reason: str) -> None:
        if self.status != STATUS_IN_PROGRESS:
            return
        self.status = STATUS_FAILED
        self.error = reason
        self.finished_ts = time.time()
        self.updated_ts = self.finished_ts
        log.warning("传输 %s（%s -> %s）失败：%s", self.id, self.client_addr, self.version.id, reason)

    def _complete(self) -> None:
        if self.status != STATUS_IN_PROGRESS:
            return
        self.status = STATUS_COMPLETED
        self.finished_ts = time.time()
        self.updated_ts = self.finished_ts
        log.info(
            "传输 %s 完成：version=%s bytes=%d acked=%d retrans=%d read=%d",
            self.id, self.version.id, self.file_size,
            self.acknowledged_bytes, self.retransmissions, self.bytes_read_from_file,
        )

    # -------------------------------------------------------------- packets
    def handle_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        """由共享 UDP 协议回调调用（事件循环线程）。"""
        if addr != self.client_addr:
            # 同一套接字上来自其他地址的包不应路由到本会话。
            log.debug("传输 %s 收到非客户端地址 %s 的包，忽略", self.id, addr)
            return
        if len(data) < 2:
            return
        opcode = struct.unpack("!H", data[:2])[0]
        self.updated_ts = time.time()

        if opcode == OP_ACK:
            if len(data) < 4:
                return
            block = struct.unpack("!H", data[2:4])[0]
            if self.status != STATUS_IN_PROGRESS:
                return
            # 只有“本次传输所等块”的 ACK 才入队推进；
            # 重复/迟到/越序 ACK 在此直接忽略。
            if block == self.awaited_block and self.awaited_block != 0:
                self._ack_queue.put_nowait(block)
            else:
                log.info(
                    "传输 %s 忽略块 %d 的 ACK（当前等待 %d，状态 %s）",
                    self.id, block, self.awaited_block, self.status,
                )
            return

        if opcode == OP_ERROR:
            code = struct.unpack("!H", data[2:4])[0] if len(data) >= 4 else 0
            message = data[4:].split(b"\x00", 1)[0].decode("utf-8", errors="replace")
            self._fail(f"客户端发来 TFTP ERROR：code={code} message={message or '（无描述）'}")
            # 驱动协程正阻塞在等 ACK，取消它以释放文件句柄。
            self.cancel()
            return

        # 客户端不应发来 DATA/RRQ；忽略。
        log.debug("传输 %s 忽略意外 opcode=%d", self.id, opcode)

    def _send_data(self, block: int, payload: bytes) -> None:
        packet = struct.pack("!HH", OP_DATA, block) + payload
        self._current_packet = packet
        self.awaited_block = block
        self.data_packets_sent += 1
        self.server.send_to(packet, self.client_addr)

    def _retransmit_current(self) -> None:
        if self._current_packet is None:
            return
        self.data_packets_sent += 1
        self.retransmissions += 1
        self.last_retransmit_at = time.time()
        self.updated_ts = self.last_retransmit_at
        self.server.send_to(self._current_packet, self.client_addr)
        log.info(
            "传输 %s 超时，重发块 %d（第 %d 次重发）",
            self.id, self.awaited_block, self.retransmissions,
        )

    def _read_chunk(self) -> bytes:
        assert self._file is not None
        chunk = self._file.read(BLOCK_SIZE)
        self.bytes_read_from_file += len(chunk)
        return chunk

    def _classify_sent_chunk(self, chunk: bytes) -> None:
        """根据刚读出并发出的块内容决定等待 ACK 后的阶段。"""
        if len(chunk) < BLOCK_SIZE:
            # 短块（含 0 字节文件的唯一空块）：其 ACK 后传输结束。
            self._phase = PHASE_SHORT_FINAL
        elif self.bytes_read_from_file >= self.file_size:
            # 刚发出的是满块且文件已读到末尾 => 文件大小恰为 512 整数倍，
            # 还需要在该块 ACK 后补发一个空尾块。
            self._phase = PHASE_EMPTY_TAIL_PENDING
        else:
            self._phase = PHASE_MORE

    async def _wait_expected_ack(self, expected_block: int) -> int | None:
        """等待期望块的 ACK；超时返回 None；丢弃队列里的陈旧 ACK。"""
        while True:
            try:
                block = await asyncio.wait_for(
                    self._ack_queue.get(), timeout=self.settings.tftp_timeout
                )
            except asyncio.TimeoutError:
                return None
            if block == expected_block:
                return block
            # 队列中可能残留上一块的重复 ACK（在推进前已入队），丢弃后继续等。
            log.debug("传输 %s 丢弃陈旧 ACK 块 %d（期望 %d）", self.id, block, expected_block)

    # --------------------------------------------------------------- driver
    async def _run(self) -> None:
        try:
            # 钉住的版本文件在整个传输期间保持打开；换版不影响此句柄。
            self._file = open(self.version.path, "rb")  # noqa: SIM115（生命周期随会话）
            first = self._read_chunk()
            self._send_data(1, first)
            self._classify_sent_chunk(first)

            while self.status == STATUS_IN_PROGRESS:
                ack_block = await self._wait_expected_ack(self.awaited_block)

                if ack_block is None:
                    # 超时：重试用尽则失败，否则重发当前块并继续等同一个 ACK。
                    if self.retransmissions >= self.settings.tftp_max_retries:
                        self._fail(
                            f"等待块 {self.awaited_block} 的 ACK 超时，"
                            f"已重发 {self.retransmissions} 次（上限 "
                            f"{self.settings.tftp_max_retries}）仍无确认"
                        )
                        return
                    self._retransmit_current()
                    continue

                # 收到本次所等块的确认 —— 唯一的推进条件。
                self.acked_block = ack_block
                # 已确认字节按块覆盖计算；空尾块的 ACK 不会增加字节数，
                # 但 min(ack*512, size) 在整数倍场景下恰为文件总大小。
                self.acknowledged_bytes = min(ack_block * BLOCK_SIZE, self.file_size)
                self.updated_ts = time.time()

                if self._phase == PHASE_SHORT_FINAL:
                    self._complete()
                    return

                if self._phase == PHASE_EMPTY_TAIL_PENDING:
                    # 最后一个满块已确认：发送 0 字节空尾块（块号 +1），
                    # 并且必须等它的 ACK 才能完成。
                    empty_block = ack_block + 1
                    self._send_data(empty_block, b"")
                    self._phase = PHASE_EMPTY_TAIL_WAIT
                    continue

                if self._phase == PHASE_EMPTY_TAIL_WAIT:
                    self._complete()
                    return

                # PHASE_MORE：读下一块并发送。
                chunk = self._read_chunk()
                next_block = ack_block + 1
                self._send_data(next_block, chunk)
                self._classify_sent_chunk(chunk)
        except asyncio.CancelledError:
            log.info("传输 %s 被取消（%s）", self.id, self.status)
            raise
        except Exception as exc:  # 任何意外都记为该笔失败，不影响服务与其他终端
            log.exception("传输 %s 驱动异常", self.id)
            self._fail(f"服务端传输异常：{type(exc).__name__}: {exc}")
        finally:
            if self._file is not None:
                try:
                    self._file.close()
                except OSError:
                    pass

    # -------------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "status": self.status,
            "client": {"ip": self.client_addr[0], "port": self.client_addr[1]},
            "tftp_listen_port": self.settings.tftp_port,
            "requested_filename": self.requested_name,
            "version_id": self.version.id,
            "version_filename": self.version.filename,
            "tftp_name": self.version.tftp_name,
            "file_size": self.file_size,
            "block_size": self.block_size,
            "awaited_block": self.awaited_block,
            "acked_block": self.acked_block,
            "acknowledged_bytes": self.acknowledged_bytes,
            "bytes_read_from_file": self.bytes_read_from_file,
            "retransmissions": self.retransmissions,
            "data_packets_sent": self.data_packets_sent,
            "last_retransmit_at": _iso(self.last_retransmit_at),
            "started_at": _iso(self.started_ts),
            "updated_at": _iso(self.updated_ts),
            "finished_at": _iso(self.finished_ts),
            "error": self.error,
        }


class WriteSession:
    """单笔 TFTP WRQ 日志接收（服务端为接收方）的状态与事件处理。

    与读会话的停等驱动不同，写会话是事件驱动的：每个 DATA 报文在 UDP 回调
    （事件循环线程）内同步完成“块号校验 -> 本单上限/共享额度校验 -> 写暂存 ->
    （终止块时）fsync+原子提交+meta -> 发 ACK”。另有一个空闲看门狗协程负责
    对“客户端中途消失”的超时清理。

    关键正确性约定：
    - 只接受 ``block == next_block`` 的 DATA 写入；``block < next_block`` 的
      重复/重传 DATA 只重发对应 ACK，绝不重复写入（重复 DATA 不重复写）。
    - 终止块是长度 < 512 的 DATA：非整块文件的最后短块，或整块文件末尾的
      0 字节空尾块。只有终止块把暂存原子提交为正式日志后，才发出该块的
      最后 ACK —— 保证“日志完整落盘且可从 API 取回后才发最后 ACK”。
    - 完成后若末块被重传（最后 ACK 丢失），按原块号幂等重发同一个 ACK，
      不再提交；快照里 ``final_ack_resent`` 记录这种确认重发次数。
    - 超时 / 超本单上限 / 共享额度不足 / 写盘失败都走同一个失败收尾：
      关闭并删除暂存、订单置 failed、释放额度计数，原 order 可重新 WRQ。
    """

    def __init__(
        self,
        *,
        transfer_id: str,
        client_addr: tuple[str, int],
        order: LogOrder,
        settings: Settings,
        server: "TftpServer",
        log_store: LogOrderStore,
        quota: StagingQuota,
        staging_file: Any,
        staging_path: Path,
    ) -> None:
        self.id = transfer_id
        self.client_addr = client_addr
        self.order = order
        self.settings = settings
        self.server = server
        self.log_store = log_store
        self.quota = quota

        self.status: str = STATUS_IN_PROGRESS
        self.error: str | None = None

        self.requested_name = order.tftp_filename
        self.order_id = order.id
        self.max_bytes = order.max_bytes
        self.block_size = BLOCK_SIZE

        # 下一个期望按序到达的 DATA 块号（WRQ 的 ACK0 之后从块 1 开始）。
        self.next_block = 1
        # 已发出的最后一个 ACK 块号；受理 WRQ 后立即发 ACK0。
        self.last_ack_block = 0
        # 终止块（其 ACK 是“最后 ACK”）的块号，完成后用于幂等重确认。
        self.final_block: int | None = None

        # 唯一按序写入暂存的字节数 / 块数（重复块不计）。
        self.bytes_written = 0
        self.blocks_written = 0
        # 收到的 DATA 报文总数（含重传）与重复 DATA 数。
        self.data_datagrams_received = 0
        self.duplicate_data_blocks = 0
        # 完成后因末块重传而重发最终 ACK 的次数。
        self.final_ack_retransmissions = 0
        # 成功提交正式日志的次数（正常恒为 1；重复末块不会再次提交）。
        self.commits = 0
        self.sha256: str | None = None

        # 本会话当前占用共享额度的暂存字节（= 已成功写入的字节累计）。
        self.charged_bytes = 0
        self._quota_closed = False

        self.started_ts = time.time()
        self.updated_ts = self.started_ts
        self.finished_ts: float | None = None
        self._last_activity_mono = time.monotonic()

        self._file = staging_file
        self._staging_path = staging_path
        self._digest = hashlib.sha256()
        self._watchdog_task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        self._watchdog_task = asyncio.create_task(self._watchdog())

    def cancel(self) -> None:
        """服务关停/被新请求取代时取消看门狗并关闭暂存句柄（不提交）。"""
        if self._watchdog_task is not None and not self._watchdog_task.done():
            self._watchdog_task.cancel()
        self._close_file()

    def _close_file(self) -> None:
        if self._file is not None:
            try:
                self._file.close()
            except OSError:
                pass
            self._file = None

    def _release_quota(self) -> None:
        """释放本会话占用的共享额度与并发计数；全生命周期恰好一次。"""
        if self._quota_closed:
            return
        self._quota_closed = True
        if self.charged_bytes:
            self.quota.release(self.charged_bytes)
            self.charged_bytes = 0
        self.quota.leave_receive()

    def _mark_failed(self, reason: str) -> None:
        if self.status != STATUS_IN_PROGRESS:
            return
        self.status = STATUS_FAILED
        self.error = reason
        self.finished_ts = time.time()
        self.updated_ts = self.finished_ts
        log.warning(
            "写单 %s（order=%s，%s）失败：%s",
            self.id, self.order_id, self.client_addr, reason,
        )

    def _mark_completed(self) -> None:
        self.status = STATUS_COMPLETED
        self.finished_ts = time.time()
        self.updated_ts = self.finished_ts

    def _fail_and_cleanup(
        self, reason: str, *, tftp_code: int = ERR_ACCESS_VIOLATION, notify: bool = True
    ) -> None:
        """统一失败收尾：状态 -> 停看门狗 -> 关句柄 -> 释放额度 -> 清暂存 -> 订单 failed -> ERROR。"""
        if self.status != STATUS_IN_PROGRESS:
            return
        self._mark_failed(reason)
        if self._watchdog_task is not None and not self._watchdog_task.done():
            self._watchdog_task.cancel()
        self._close_file()
        self._release_quota()
        try:
            self.log_store.discard_staging(self.order)
            self.log_store.mark_failed(self.order, reason)
        except Exception:  # 存储收尾异常不应影响 UDP 服务与其他会话
            log.exception("写单 %s 失败收尾（清理/订单状态）异常", self.id)
        if notify:
            try:
                self.server.send_tftp_error(self.client_addr, tftp_code, reason[:500])
            except Exception:  # noqa: BLE001
                log.debug("写单 %s 发送 ERROR 失败", self.id, exc_info=True)

    def supersede(self, reason: str) -> None:
        """同一客户端地址发起新请求而取代本会话：清理但不回 ERROR（新请求即将应答）。"""
        self._fail_and_cleanup(reason, notify=False)

    def _fail(self, reason: str) -> None:
        """与 TransferSession._fail 同名的终结入口（服务端同地址取代逻辑统一调用）。"""
        self._fail_and_cleanup(reason, notify=False)

    # -------------------------------------------------------------- packets
    def send_ack(self, block: int) -> None:
        self.last_ack_block = block
        self.server.send_to(struct.pack("!HH", OP_ACK, block), self.client_addr)

    def resend_initial_ack(self) -> None:
        """重复 WRQ（ACK0 丢失）时幂等重发 ACK0。"""
        self.server.send_to(struct.pack("!HH", OP_ACK, 0), self.client_addr)
        self.last_ack_block = 0

    # ------------------------------------------------------------- watchdog
    async def _watchdog(self) -> None:
        try:
            while True:
                await asyncio.sleep(self.settings.log_idle_timeout)
                if self.status != STATUS_IN_PROGRESS:
                    return
                idle_for = time.monotonic() - self._last_activity_mono
                if idle_for >= self.settings.log_idle_timeout:
                    self._fail_and_cleanup(
                        f"WRQ 接收空闲超时：{self.settings.log_idle_timeout:.1f}s 内未收到 "
                        f"DATA（已收 {self.blocks_written} 块/{self.bytes_written} 字节），"
                        "未完成内容已清除，原单可重新 WRQ"
                    )
                    return
        except asyncio.CancelledError:
            raise

    # -------------------------------------------------------------- datagrams
    def handle_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        """由共享 UDP 协议回调调用（事件循环线程）。"""
        if addr != self.client_addr:
            log.debug("写单 %s 收到非客户端地址 %s 的包，忽略", self.id, addr)
            return
        if len(data) < 2:
            return
        opcode = struct.unpack("!H", data[:2])[0]
        self.updated_ts = time.time()
        self._last_activity_mono = time.monotonic()

        if opcode == OP_ERROR:
            code = struct.unpack("!H", data[2:4])[0] if len(data) >= 4 else 0
            message = data[4:].split(b"\x00", 1)[0].decode("utf-8", errors="replace")
            self._fail_and_cleanup(
                f"客户端发来 TFTP ERROR：code={code} message={message or '（无描述）'}",
                notify=False,
            )
            return

        if opcode != OP_DATA or len(data) < 4:
            log.debug("写单 %s 忽略意外 opcode=%d", self.id, opcode)
            return

        block = struct.unpack("!H", data[2:4])[0]
        payload = data[4:]
        self.data_datagrams_received += 1

        if self.status == STATUS_COMPLETED:
            # 日志已提交、最后 ACK 可能丢失：客户端重传末块（或旧块）。
            # 幂等重发对应 ACK 确认“原结果”，绝不重新写入/提交。
            self.duplicate_data_blocks += 1
            if self.final_block is not None and block == self.final_block:
                self.final_ack_retransmissions += 1
                log.info(
                    "写单 %s（order=%s）末块 %d 被重传：重发最终 ACK %d（原结果 "
                    "size=%d sha256=%s，不重复写入）",
                    self.id, self.order_id, block, block, self.bytes_written, self.sha256,
                )
            else:
                log.info("写单 %s 完成后收到旧块 %d 重传，重发 ACK %d", self.id, block, block)
            self.send_ack(block)
            return

        if self.status == STATUS_FAILED:
            # 失败收尾已发 ERROR/清理；迟到 DATA 不再处理。
            return

        # 进行中：重复/重传的旧块只补 ACK。
        if block < self.next_block:
            self.duplicate_data_blocks += 1
            log.info(
                "写单 %s 收到重复 DATA 块 %d（期望下一块 %d）：重发 ACK，不重复写入",
                self.id, block, self.next_block,
            )
            self.send_ack(block)
            return

        if block > self.next_block:
            # 严格停等 + 512 块下不应出现越序；忽略并等待客户端重传正确块。
            log.warning(
                "写单 %s 收到越序 DATA 块 %d（期望 %d），忽略", self.id, block, self.next_block
            )
            return

        # ---- block == next_block：唯一允许写入的新块 -----------------------
        projected = self.bytes_written + len(payload)
        if projected > self.order.max_bytes:
            self._fail_and_cleanup(
                f"日志超出本单接收上限：order={self.order_id} max_bytes={self.order.max_bytes}，"
                f"收到块 {block}（{len(payload)}B）后累计将达 {projected}B；"
                "未完成内容已清除，原单可按更小日志重新 WRQ",
                tftp_code=ERR_ACCESS_VIOLATION,
            )
            return

        if not self.quota.charge(len(payload)):
            self._fail_and_cleanup(
                f"并发接收暂存额度不足：块 {block} 需占用 {len(payload)}B，"
                f"共享额度已用 {self.quota.used_bytes}/{self.quota.total_bytes}；"
                "本笔被拒，其他上传/下载不受影响，原单可稍后重传",
                tftp_code=ERR_DISK_FULL,
            )
            return

        # 写暂存（写盘失败也走统一清理）。
        try:
            assert self._file is not None
            self._file.write(payload)
            self._file.flush()
        except OSError as exc:
            # 该块额度已记账但未写成，立即回滚这笔 charge。
            self.quota.release(len(payload))
            self._fail_and_cleanup(
                f"写盘失败：{type(exc).__name__}: {exc}；未完成内容已清除，原单可重传",
                tftp_code=ERR_DISK_FULL,
            )
            return

        self.bytes_written += len(payload)
        self.blocks_written += 1
        self.charged_bytes += len(payload)
        self._digest.update(payload)

        if len(payload) < BLOCK_SIZE:
            # 终止块：短块（含整块文件末尾的 0 字节空尾块，以及 0 字节文件的块1空块）。
            self._finalize_terminal(block)
            return

        # 满块：确认后等下一块；若文件恰为 512 整数倍，客户端下一块是 0 字节空尾块。
        self.last_ack_block = block
        self.next_block += 1
        self.send_ack(block)

    # -------------------------------------------------------------- finalize
    def _finalize_terminal(self, block: int) -> None:
        """终止块到达：先持久化+提交（API 可取回），成功后才发最后 ACK。"""
        try:
            # 关闭暂存句柄（缓冲落 OS）；commit_completed 内还会 fsync 并原子 rename。
            self._close_file()
            digest_hex = self._digest.hexdigest()
            self.log_store.commit_completed(
                self.order,
                staging_path=self._staging_path,
                size=self.bytes_written,
                sha256=digest_hex,
                client={"ip": self.client_addr[0], "port": self.client_addr[1]},
            )
        except BaseException as exc:  # 落盘/提交任何失败都清理，原单可重传
            log.exception("写单 %s 日志提交失败", self.id)
            self._fail_and_cleanup(
                f"日志完整落盘/提交失败：{type(exc).__name__}: {exc}；"
                "未完成内容已清除，原单可重传",
                tftp_code=ERR_DISK_FULL,
            )
            return

        # 到此：正式 log 已原子就位、meta.json 已写 completed —— API 已可取回。
        self.sha256 = digest_hex
        self.commits += 1
        self.final_block = block
        self.last_ack_block = block
        self._release_quota()
        if self._watchdog_task is not None and not self._watchdog_task.done():
            self._watchdog_task.cancel()
        self._mark_completed()
        # 关键顺序：最后 ACK 在“落盘且 API 可取回”之后发送。
        self.send_ack(block)
        log.info(
            "写单 %s 完成：order=%s filename=%s bytes=%d blocks=%d final_block=%d "
            "sha256=%s 已落盘并可经 API 取回，最后 ACK 块 %d 已发送（DATA 报文 %d，重复块 %d）",
            self.id, self.order_id, self.requested_name, self.bytes_written,
            self.blocks_written, block, self.sha256, block,
            self.data_datagrams_received, self.duplicate_data_blocks,
        )

    # -------------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "direction": "write",
            "kind": "log_upload",
            "status": self.status,
            "client": {"ip": self.client_addr[0], "port": self.client_addr[1]},
            "tftp_listen_port": self.settings.tftp_port,
            "requested_filename": self.requested_name,
            "order_id": self.order_id,
            "order_filename": self.order.tftp_filename,
            "max_bytes": self.max_bytes,
            "file_size": self.bytes_written,
            "block_size": self.block_size,
            "awaited_block": self.next_block,
            "acked_block": self.last_ack_block,
            "final_block": self.final_block,
            "acknowledged_bytes": self.bytes_written if self.status == STATUS_COMPLETED else 0,
            "blocks_written": self.blocks_written,
            "data_datagrams_received": self.data_datagrams_received,
            "duplicate_data_blocks": self.duplicate_data_blocks,
            "final_ack_retransmissions": self.final_ack_retransmissions,
            "commits": self.commits,
            "quota_charged_bytes": self.charged_bytes,
            "sha256": self.sha256,
            "last_retransmit_at": None,
            "started_at": _iso(self.started_ts),
            "updated_at": _iso(self.updated_ts),
            "finished_at": _iso(self.finished_ts),
            "error": self.error,
        }


class TftpProtocol(asyncio.DatagramProtocol):
    """共享 UDP 套接字的协议回调，全部委托给 TftpServer。"""

    def __init__(self, server: "TftpServer") -> None:
        self.server = server

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.server.on_datagram(data, addr)

    def error_received(self, exc: BaseException) -> None:
        # 常见于对端已关闭端口后的 ICMP 端口不可达；记录即可，不影响服务。
        log.debug("TFTP 套接字收到异步错误：%r", exc)

    def connection_lost(self, exc: BaseException | None) -> None:
        log.info("TFTP 监听套接字关闭：%r", exc)


class TftpServer:
    """TFTP 监听服务：一个 UDP 套接字 + 按客户端地址路由会话。

    同时承载两类请求：
    - RRQ（读引导文件）：按 active 版本快照走 TransferSession；
    - WRQ（回传诊断日志）：按 API 预建的 LogOrder 走 WriteSession，
      并受共享 StagingQuota 与每单 max_bytes 约束。
    """

    def __init__(
        self,
        settings: Settings,
        store: VersionStore,
        registry: TransferRegistry,
        log_store: LogOrderStore | None = None,
        quota: StagingQuota | None = None,
    ) -> None:
        self.settings = settings
        self.store = store
        self.registry = registry
        self.log_store = log_store or LogOrderStore(settings.data_dir, settings.log_max_limit)
        self.quota = quota or StagingQuota(settings.log_staging_quota)
        self._transport: asyncio.DatagramTransport | None = None
        self._sessions_by_addr: dict[tuple[str, int], Any] = {}
        # 每个接收单（order_id）同时只允许一笔在途写会话。
        self._write_sessions_by_order: dict[str, WriteSession] = {}

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._transport, _protocol = await loop.create_datagram_endpoint(
            lambda: TftpProtocol(self),
            local_addr=(self.settings.tftp_host, self.settings.tftp_port),
        )
        log.info(
            "TFTP octet 服务已启动：UDP %s:%d（块长 %d，ACK 超时 %.2fs，最大重发 %d）",
            self.settings.tftp_host,
            self.settings.tftp_port,
            BLOCK_SIZE,
            self.settings.tftp_timeout,
            self.settings.tftp_max_retries,
        )

    async def stop(self) -> None:
        for session in self.registry.all():
            session.cancel()
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        log.info("TFTP 服务已停止")

    def send_to(self, packet: bytes, addr: tuple[str, int]) -> None:
        if self._transport is not None:
            self._transport.sendto(packet, addr)

    def send_tftp_error(self, addr: tuple[str, int], code: int, message: str) -> None:
        self.send_to(build_rrq_reply_error(code, message), addr)

    # ------------------------------------------------------------- dispatch
    def on_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        if len(data) < 2:
            return
        opcode = struct.unpack("!H", data[:2])[0]

        if opcode == OP_RRQ:
            self._handle_rrq(data, addr)
            return

        if opcode == OP_WRQ:
            self._handle_wrq(data, addr)
            return

        session = self._sessions_by_addr.get(addr)
        if session is None:
            # 没有对应传输的 ACK/DATA/ERROR：按 RFC 回 Unknown TID。
            if opcode in (OP_ACK, OP_DATA, OP_ERROR):
                log.info("来自 %s 的 opcode=%d 无对应传输，回 ERROR unknown TID", addr, opcode)
                self.send_tftp_error(addr, ERR_UNKNOWN_TID, "unknown transfer ID")
            return
        session.handle_datagram(data, addr)

    @staticmethod
    def _name_matches(requested: str, version: VersionInfo) -> bool:
        requested_base = requested.replace("\\", "/").split("/")[-1].strip()
        candidates = {version.tftp_name, version.filename, Path(version.filename).name}
        return requested in candidates or requested_base in candidates

    def _handle_rrq(self, data: bytes, addr: tuple[str, int]) -> None:
        parsed = parse_rrq(data)
        if parsed is None:
            self.send_tftp_error(addr, ERR_ILLEGAL_OPERATION, "malformed RRQ")
            log.warning("来自 %s 的畸形 RRQ", addr)
            return
        filename, mode, options = parsed
        if options:
            log.debug("RRQ 选项（本服务固定 512 块长，忽略选项）：%s", options)

        if mode != "octet":
            self.send_tftp_error(
                addr, ERR_ILLEGAL_OPERATION,
                f"only octet mode is supported, requested mode={mode!r}",
            )
            log.warning("RRQ %r 模式=%r 不支持，来自 %s", filename, mode, addr)
            return

        # 换版点：只在 RRQ 到达的这一刻解析 active 版本并快照进会话。
        version = self.store.active_version
        if version is None:
            self.send_tftp_error(
                addr, ERR_FILE_NOT_FOUND,
                "no active boot version: upload a version via FastAPI and activate it first",
            )
            log.warning("RRQ %r 来自 %s 被拒：尚无已激活版本", filename, addr)
            return

        if not self._name_matches(filename, version):
            self.send_tftp_error(
                addr, ERR_FILE_NOT_FOUND,
                f"file {filename!r} not found; active version {version.id} "
                f"serves tftp_name={version.tftp_name!r}",
            )
            log.warning(
                "RRQ 文件名不匹配：requested=%r active=%s tftp_name=%r（来自 %s）",
                filename, version.id, version.tftp_name, addr,
            )
            return

        # 同一客户端地址若仍有在途会话（罕见，例如复用源端口），先终结旧会话。
        previous = self._sessions_by_addr.get(addr)
        if previous is not None and previous.status == STATUS_IN_PROGRESS:
            previous._fail("同一客户端地址发起了新的 RRQ，旧传输被取代")
            previous.cancel()

        transfer_id = "tf-" + uuid.uuid4().hex[:12]
        session = TransferSession(
            transfer_id=transfer_id,
            client_addr=addr,
            requested_name=filename,
            version=version,
            settings=self.settings,
            server=self,
        )
        self._sessions_by_addr[addr] = session
        self.registry.add(session)
        session.start()
        log.info(
            "新传输 %s：%s 请求 %r -> 钉住版本 %s（%s, %d 字节），客户端 %s",
            transfer_id, addr, filename, version.id, version.tftp_name, version.size, addr,
        )

    # ------------------------------------------------------------- WRQ（日志回传）
    def _find_order_by_filename(self, requested: str) -> LogOrder | None:
        """把 WRQ 文件名映射到 API 预建的接收单。

        优先精确匹配本单专用文件名（``logs/<order_id>.log``），
        也接受仅带 basename（``<order_id>.log``）的客户端。
        """
        requested_clean = requested.replace("\\", "/").strip()
        requested_base = requested_clean.split("/")[-1].strip()
        for order in self.log_store.list_orders():
            dedicated = order.tftp_filename.replace("\\", "/")
            dedicated_base = dedicated.split("/")[-1]
            if requested_clean == dedicated or requested_base == dedicated_base:
                return order
        return None

    def _handle_wrq(self, data: bytes, addr: tuple[str, int]) -> None:
        parsed = parse_wrq(data)
        if parsed is None:
            self.send_tftp_error(addr, ERR_ILLEGAL_OPERATION, "malformed WRQ")
            log.warning("来自 %s 的畸形 WRQ", addr)
            return
        filename, mode, options = parsed
        if options:
            log.debug("WRQ 选项（本服务固定 512 块长，忽略选项）：%s", options)

        if mode != "octet":
            self.send_tftp_error(
                addr, ERR_ILLEGAL_OPERATION,
                f"only octet mode is supported, requested mode={mode!r}",
            )
            log.warning("WRQ %r 模式=%r 不支持，来自 %s", filename, mode, addr)
            return

        order = self._find_order_by_filename(filename)
        if order is None:
            self.send_tftp_error(
                addr,
                ERR_FILE_NOT_FOUND,
                f"no log order matches WRQ filename {filename!r}; "
                "create a receive order via POST /api/log-orders first and use its filename",
            )
            log.warning("WRQ %r 来自 %s 被拒：找不到对应的日志接收单", filename, addr)
            return

        # 已完成的日志不可覆盖：协议层直接拒绝（API 也只有只读 /content）。
        if order.status == ORDER_COMPLETED or (self.log_store.final_path(order).exists()):
            self.send_tftp_error(
                addr,
                ERR_FILE_EXISTS,
                f"log order {order.id} ({order.tftp_filename}) is already completed; "
                "completed logs are immutable",
            )
            log.warning("WRQ %r -> order=%s 来自 %s 被拒：日志已完成，不可覆盖",
                        filename, order.id, addr)
            return

        # 每个接收单同时只收一笔：同地址重复 WRQ 视为 ACK0 丢失后的重发，幂等重发 ACK0；
        # 不同地址对同一单发起 WRQ 则拒绝。
        order_session = self._write_sessions_by_order.get(order.id)
        if order_session is not None and order_session.status == STATUS_IN_PROGRESS:
            if order_session.client_addr == addr:
                order_session.resend_initial_ack()
                log.info("写单 order=%s 收到同地址重复 WRQ（ACK0 可能丢失），重发 ACK0", order.id)
                return
            self.send_tftp_error(
                addr,
                ERR_ACCESS_VIOLATION,
                f"log order {order.id} already has an active WRQ from another client; "
                "each order accepts only one receive at a time",
            )
            log.warning("WRQ order=%s 来自 %s 被拒：该单已有在途接收 %s",
                        order.id, addr, order_session.client_addr)
            return

        # 受理点额度闸门：共享暂存额度已无余量时，本笔在受理阶段即被拒
        # （逐块 charge 是第二道闸门，处理单笔块使累计超额的情况）。
        if self.quota.remaining_bytes <= 0:
            self.send_tftp_error(
                addr,
                ERR_DISK_FULL,
                f"shared staging quota exhausted ({self.quota.used_bytes}/"
                f"{self.quota.total_bytes} bytes); reject this order now and retry later",
            )
            log.warning(
                "WRQ order=%s filename=%r 来自 %s 在受理点被拒：共享暂存额度已满 %d/%d",
                order.id, filename, addr, self.quota.used_bytes, self.quota.total_bytes,
            )
            return

        # 同一客户端地址若残留其他在途会话（复用源端口的罕见情况），先静默取代。
        previous = self._sessions_by_addr.get(addr)
        if previous is not None and previous.status == STATUS_IN_PROGRESS and previous is not order_session:
            previous._fail("同一客户端地址发起了新的 TFTP 请求，旧传输被取代")
            previous.cancel()

        try:
            staging_file = self.log_store.open_staging(order)
        except OSError as exc:
            self.send_tftp_error(
                addr, ERR_DISK_FULL, f"cannot create staging file for order {order.id}: {exc}"
            )
            log.exception("WRQ order=%s 创建暂存文件失败", order.id)
            return

        transfer_id = "wt-" + uuid.uuid4().hex[:12]
        session = WriteSession(
            transfer_id=transfer_id,
            client_addr=addr,
            order=order,
            settings=self.settings,
            server=self,
            log_store=self.log_store,
            quota=self.quota,
            staging_file=staging_file,
            staging_path=self.log_store.staging_path(order),
        )
        self._sessions_by_addr[addr] = session
        self._write_sessions_by_order[order.id] = session
        self.registry.add(session)
        self.quota.enter_receive()
        try:
            self.log_store.mark_receiving(order, client={"ip": addr[0], "port": addr[1]})
        except OSError:
            log.exception("写单 order=%s 状态落盘失败（不影响本次接收）", order.id)
        session.start()
        # WRQ 的标准应答：ACK 块号 0。此后客户端才开始发 DATA 块 1。
        session.send_ack(0)
        log.info(
            "新 WRQ 日志接收 %s：order=%s filename=%r 本单上限=%dB 共享额度=%d/%dB 客户端 %s",
            transfer_id, order.id, filename, order.max_bytes,
            self.quota.used_bytes, self.quota.total_bytes, addr,
        )
