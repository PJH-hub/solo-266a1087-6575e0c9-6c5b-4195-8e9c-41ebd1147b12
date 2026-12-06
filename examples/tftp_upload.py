#!/usr/bin/env python3
"""本地 TFTP(octet) WRQ 上传（日志回传）示例 —— 仅使用 Python 标准库。

典型用法（文件名来自 POST /api/log-orders 的响应 ``filename``）：

    python3 examples/tftp_upload.py \\
        --host 127.0.0.1 --port 69 \\
        --name logs/lo-ab12cd34ef56.log \\
        --file /tmp/diag.log

故障注入（模拟“最后一个 ACK 丢失”：客户端丢弃末块的首个 ACK，
超时后重传末块；服务端幂等重发原 ACK，日志不重复写入）：

    python3 examples/tftp_upload.py --name logs/lo-....log \\
        --file /tmp/diag-2048.bin --drop-final-ack --timeout 0.3

也可作为模块被测试脚本导入：

    from tftp_upload import TftpUploadClient, build_log_blocks
    stats = TftpUploadClient(host="127.0.0.1", port=16969,
                             ack_filter=lambda block, attempt: block == 3 and attempt == 1
                             ).upload("logs/lo-x.log", data)

协议行为（RFC 1350 写方向子集，固定 512 块）：
- 发 WRQ(octet)，先等服务端 ACK 块 0（丢失则重发 WRQ）；
- 按 512 字节切块依次发 DATA，逐块等对应 ACK；超时重传当前 DATA；
- 文件大小恰为 512 整数倍时，最后补发一个 0 字节空尾块（块号 N+1）；
  0 字节文件则只发一个块 1 的 0 字节 DATA；
- 收到 TFTP ERROR 立即抛出；
- ``ack_filter(block, attempt)`` 返回 True 表示“丢弃本次收到的 ACK”，
  用于在客户端侧注入末块/任意块确认丢失（随后靠超时重传 DATA 恢复）。
"""

from __future__ import annotations

import argparse
import socket
import struct
import sys
import time
from pathlib import Path
from typing import Callable

OP_RRQ = 1
OP_WRQ = 2
OP_DATA = 3
OP_ACK = 4
OP_ERROR = 5
BLOCK_SIZE = 512

# ack_filter(block, attempt) -> bool：返回 True 表示丢弃这次收到的 ACK。
AckFilter = Callable[[int, int], bool]
AckCallback = Callable[[int, int], None]


class TftpUploadError(RuntimeError):
    pass


def build_wrq(name: str, mode: str = "octet") -> bytes:
    return (
        struct.pack("!H", OP_WRQ)
        + name.encode("utf-8")
        + b"\x00"
        + mode.encode("ascii")
        + b"\x00"
    )


def build_data(block: int, payload: bytes) -> bytes:
    return struct.pack("!HH", OP_DATA, block) + payload


def build_log_blocks(data: bytes) -> list[bytes]:
    """按服务端相同规则切块：512 满块 + 必要时 0 字节空尾块。

    - 非 512 整数倍：最后一块为 <512 的短块（终止块）；
    - 恰为 512 整数倍（含空文件）：末尾追加一个 0 字节空块作为终止块。
    """
    if len(data) == 0:
        return [b""]
    blocks = [data[i : i + BLOCK_SIZE] for i in range(0, len(data), BLOCK_SIZE)]
    if len(data) % BLOCK_SIZE == 0:
        blocks.append(b"")
    return blocks


def final_block_number(data: bytes) -> int:
    return len(build_log_blocks(data))


class TftpUploadClient:
    """带丢 ACK 注入与重传的 TFTP WRQ 发送端（引导环境诊断日志回传模拟）。"""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 69,
        *,
        socket_timeout: float = 0.5,
        deadline: float = 30.0,
        max_retries: int = 10,
        ack_filter: AckFilter | None = None,
        on_ack: AckCallback | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.socket_timeout = socket_timeout
        self.deadline = deadline
        self.max_retries = max_retries
        self.ack_filter = ack_filter
        self.on_ack = on_ack

        self.local_port: int | None = None
        # 每个收到的 ACK：(块号, 该块第几次收到 ACK)。
        self.acks_received: list[tuple[int, int]] = []
        # 每个发出的 DATA：(块号, 负载长度, 第几次重传[0=首次])。
        self.data_sent: list[tuple[int, int, int]] = []
        self.error_packet: str | None = None

    def upload(self, name: str, data: bytes) -> dict:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(self.socket_timeout)
        server_addr = (self.host, self.port)
        deadline_at = time.monotonic() + self.deadline
        try:
            # ------------------------------------------------- WRQ -> ACK0
            wrq = build_wrq(name)
            wrq_attempts = 0
            while True:
                if time.monotonic() >= deadline_at:
                    raise TimeoutError(f"WRQ {name!r} 在 {self.deadline:.0f}s 内未收到 ACK0")
                sock.sendto(wrq, server_addr)
                if self.local_port is None:
                    self.local_port = sock.getsockname()[1]
                try:
                    packet, src_addr = sock.recvfrom(4096)
                except socket.timeout:
                    wrq_attempts += 1
                    if wrq_attempts > self.max_retries:
                        raise TimeoutError(f"WRQ {name!r} 的 ACK0 重试用尽")
                    continue
                self._handle_control_packet(packet, src_addr, expect_ack=0)
                break

            # ------------------------------------------------- DATA 停等
            blocks = build_log_blocks(data)
            for block, payload in enumerate(blocks, start=1):
                self._send_block(sock, server_addr, block, payload, deadline_at)

            return {
                "name": name,
                "bytes": len(data),
                "data_blocks": len(blocks),
                "final_block": len(blocks),
                "local_port": self.local_port,
                "acks_received": list(self.acks_received),
                "data_sent": list(self.data_sent),
            }
        finally:
            sock.close()

    def _handle_control_packet(self, packet: bytes, src_addr, *, expect_ack: int) -> None:
        if len(packet) < 2:
            return
        opcode = struct.unpack("!H", packet[:2])[0]
        if opcode == OP_ERROR:
            code = struct.unpack("!H", packet[2:4])[0] if len(packet) >= 4 else 0
            message = packet[4:].split(b"\x00", 1)[0].decode("utf-8", "replace")
            self.error_packet = f"code={code} message={message}"
            raise TftpUploadError(f"TFTP 服务器返回 ERROR {self.error_packet}")
        if opcode == OP_ACK and len(packet) >= 4:
            ack_block = struct.unpack("!H", packet[2:4])[0]
            if ack_block != expect_ack:
                raise TftpUploadError(
                    f"等待 ACK {expect_ack}，却收到 ACK {ack_block}（来源 {src_addr}）"
                )

    def _send_block(
        self,
        sock: socket.socket,
        server_addr: tuple[str, int],
        block: int,
        payload: bytes,
        deadline_at: float,
    ) -> None:
        data_packet = build_data(block, payload)
        retransmits = 0
        ack_attempt = 0
        sock.sendto(data_packet, server_addr)
        self.data_sent.append((block, len(payload), 0))

        while True:
            if time.monotonic() >= deadline_at:
                raise TimeoutError(f"块 {block} 在整体截止时间内未获确认")
            try:
                packet, _src = sock.recvfrom(4096)
            except socket.timeout:
                retransmits += 1
                if retransmits > self.max_retries:
                    raise TimeoutError(
                        f"块 {block} 的 ACK 超时，已重传 {retransmits - 1} 次仍无确认"
                    )
                # 重传的是本块的 DATA 报文（不是刚收到的 ACK）。
                sock.sendto(data_packet, server_addr)
                self.data_sent.append((block, len(payload), retransmits))
                continue

            if len(packet) < 2:
                continue
            opcode = struct.unpack("!H", packet[:2])[0]
            if opcode == OP_ERROR:
                code = struct.unpack("!H", packet[2:4])[0] if len(packet) >= 4 else 0
                message = packet[4:].split(b"\x00", 1)[0].decode("utf-8", "replace")
                self.error_packet = f"code={code} message={message}"
                raise TftpUploadError(f"TFTP 服务器返回 ERROR {self.error_packet}")
            if opcode != OP_ACK or len(packet) < 4:
                continue
            ack_block = struct.unpack("!H", packet[2:4])[0]
            if ack_block != block:
                # 停等下不应出现其他块 ACK；忽略继续等。
                continue

            ack_attempt += 1
            self.acks_received.append((block, ack_attempt))
            if self.on_ack is not None:
                self.on_ack(block, ack_attempt)
            drop = bool(self.ack_filter(block, ack_attempt)) if self.ack_filter else False
            if drop:
                # 注入：丢弃这个 ACK，等待超时后重传当前 DATA（服务端幂等补 ACK）。
                print(
                    f"[inject] 丢弃块 {block} 的第 {ack_attempt} 个 ACK，"
                    f"将在 {self.socket_timeout:.2f}s 超时后重传",
                    file=sys.stderr, flush=True,
                )
                continue
            return


def _parse_block_set(text: str | None) -> set[int]:
    result: set[int] = set()
    if not text:
        return result
    for part in text.split(","):
        part = part.strip()
        if part:
            result.add(int(part))
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="纯标准库 TFTP octet WRQ 日志上传客户端（含丢 ACK 注入）")
    parser.add_argument("--host", default="127.0.0.1", help="TFTP 服务器地址（默认 127.0.0.1）")
    parser.add_argument("--port", type=int, default=69, help="TFTP UDP 端口（默认 69）")
    parser.add_argument("--name", required=True,
                        help="WRQ 文件名，必须是 POST /api/log-orders 返回的 filename")
    parser.add_argument("--file", required=True, help="要回传的本地诊断日志路径")
    parser.add_argument("--timeout", type=float, default=0.5, help="等待 ACK 的单包超时秒数")
    parser.add_argument("--deadline", type=float, default=60.0, help="整体截止时间（秒）")
    parser.add_argument("--retries", type=int, default=10, help="单块最大重传次数")
    parser.add_argument("--drop-ack-blocks", default="",
                        help="逗号分隔块号；这些块的首个 ACK 被丢弃一次（模拟末块确认丢失）")
    parser.add_argument("--drop-final-ack", action="store_true",
                        help="丢弃终止块（最后一个 DATA 块）的首个 ACK")
    args = parser.parse_args(argv)

    path = Path(args.file)
    if not path.is_file():
        print(f"错误：日志文件不存在：{path}", file=sys.stderr)
        return 2
    data = path.read_bytes()
    final_block = final_block_number(data)
    drop_blocks = _parse_block_set(args.drop_ack_blocks)
    if args.drop_final_ack:
        drop_blocks.add(final_block)
    if drop_blocks:
        print(f"[inject] 将丢弃块 {sorted(drop_blocks)} 的首个 ACK（终止块={final_block}）",
              file=sys.stderr)

    def filter_fn(block: int, attempt: int) -> bool:
        return block in drop_blocks and attempt == 1

    client = TftpUploadClient(
        host=args.host, port=args.port,
        socket_timeout=args.timeout, deadline=args.deadline, max_retries=args.retries,
        ack_filter=filter_fn if drop_blocks else None,
    )
    stats = client.upload(args.name, data)
    print(
        f"WRQ 上传完成：{args.name} <- {path}，{stats['bytes']} 字节，"
        f"{stats['data_blocks']} 个 DATA 块（末块号 {stats['final_block']}），"
        f"收到 ACK 记录 {len(stats['acks_received'])} 条，"
        f"DATA 发送 {len(stats['data_sent'])} 次",
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
