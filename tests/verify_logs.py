#!/usr/bin/env python3
"""诊断日志 TFTP WRQ 回传功能的端到端核对脚本（纯本地、自启服务，不依赖 Docker）。

覆盖任务点名的全部行为：
  L0  API 建单校验（max_bytes 1..1 MiB、专用文件名、409/404/409、额度查询）；
  L1  正常 WRQ：3000B 非整块、2048B/512B 整块（空尾块）、0 字节；API 取回逐字节一致、
      SHA-256、落盘布局、/api/transfers 写单记录；
  L2  末块 ACK 丢失：客户端丢首个末 ACK -> 重传末块 -> 服务端幂等重发原 ACK；
      并在“首个末 ACK 到达客户端”的时刻经 API 取回日志，证明先落盘后发最后 ACK；
      1500B 短末块重传不重复写入（size/sha 不变、commits=1）；
  L3  重复 DATA 不重复写入（中间块重发）；每单同时只收一笔（异地址 WRQ 被拒、
      同地址重复 WRQ 幂等重发 ACK0）；
  L4  超过 API 填写上限 -> 收块时 TFTP ERROR + 订单 failed + 暂存清理 + 额度释放；
      原单以合规日志重传成功并可取回；
  L5  接收空闲超时 -> 清理未完成内容 + 订单 failed；原单重传成功；
  L6  共享暂存额度：收块时超额拒绝（ERROR code=3）、受理时额度为 0 拒绝（ERROR code=3）、
      完成/失败均释放额度，被拒单可重传；
  L7  并发接收 4 笔 + 失败隔离：一笔超限失败的同时，引导下载(RRQ)与版本 HTTP 上传照常；
      失败单按更小日志重传成功；
  L8  原卷重启：订单与已完成日志仍在、API 可取回；已完成单再 WRQ 被拒(code=6)；
      随仓库 examples/log_order.sh 端到端跑通；重启后 RRQ 引导下载仍正常。

运行：
    python3 tests/verify_logs.py
退出码 0 表示全部核对通过。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "examples"))

import uvicorn  # noqa: E402

from app.config import Settings  # noqa: E402
from app.logs import LogOrderStore, StagingQuota  # noqa: E402
from app.main import create_app  # noqa: E402
from app.tftp import ERR_ACCESS_VIOLATION, ERR_DISK_FULL, WriteSession  # noqa: E402
from tftp_download import TftpClient  # noqa: E402
from tftp_upload import (  # noqa: E402
    OP_ACK,
    OP_DATA,
    OP_ERROR,
    TftpUploadClient,
    build_data,
    build_wrq,
    final_block_number,
)

LOG = lambda *a: print(*a, flush=True)


class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def check(self, cond: bool, name: str, detail: str = "") -> None:
        if cond:
            self.passed += 1
            LOG(f"  ✅ PASS  {name}")
        else:
            self.failed.append(name)
            LOG(f"  ❌ FAIL  {name}" + (f"  -> {detail}" if detail else ""))


def free_port(kind: str) -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM if kind == "udp" else socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def http_get(base: str, path: str, timeout: float = 10.0):
    with urllib.request.urlopen(base + path, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def http_get_bytes(base: str, path: str, timeout: float = 10.0):
    with urllib.request.urlopen(base + path, timeout=timeout) as resp:
        return resp.status, resp.read()


def http_post_json(base: str, path: str, payload: dict | None = None, timeout: float = 15.0):
    data = json.dumps(payload or {}).encode("utf-8")
    req = urllib.request.Request(
        base + path, data=data, method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"detail": raw}


def multipart_upload(base: str, *, filename: str, content: bytes, fields: dict[str, str]):
    boundary = "----verifylogs-" + uuid.uuid4().hex
    body = bytearray()
    for key, value in fields.items():
        body += f"--{boundary}\r\n".encode()
        body += f'Content-Disposition: form-data; name="{key}"\r\n\r\n'.encode()
        body += f"{value}\r\n".encode("utf-8")
    body += f"--{boundary}\r\n".encode()
    body += (
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
    ).encode("utf-8")
    body += b"Content-Type: application/octet-stream\r\n\r\n"
    body += content
    body += f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        base + "/api/versions", data=bytes(body), method="POST",
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def wait_health(port: int, timeout: float = 25.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, _ = http_get(f"http://127.0.0.1:{port}", "/healthz", timeout=2)
            if status == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.2)
    raise RuntimeError(f"HTTP 服务 {port} 未就绪：{last!r}")


class UvicornThread:
    def __init__(self, app, port: int):
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", lifespan="on")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, name=f"uvicorn-{port}", daemon=True)

    def start(self) -> "UvicornThread":
        self.thread.start()
        wait_health(self.server.config.port)
        return self

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=20)
        if self.thread.is_alive():
            LOG(f"  [warn] uvicorn 线程 {self.server.config.port} 未在 20s 内退出")


def wait_order(base: str, oid: str, expect_status: str | None = None, timeout: float = 15.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            _, body = http_get(base, f"/api/log-orders/{oid}")
            order = body["order"]
            if expect_status is None or order["status"] == expect_status:
                return order
            last = order
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"订单 {oid} 未达到 status={expect_status}（last={last!r}）")


def find_write_record(base: str, client_port: int, expect_status: str | None = None,
                      timeout: float = 15.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            _, data = http_get(base, "/api/transfers")
            for rec in data["transfers"]:
                if rec.get("direction") == "write" and rec["client"]["port"] == client_port:
                    if expect_status is None or rec["status"] == expect_status:
                        return rec
                    last = rec
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"找不到 client_port={client_port} 的写单记录（expect={expect_status}, last={last!r}）")


def start_upload(*, tftp_port: int, name: str, data: bytes, result: dict, **kwargs) -> TftpUploadClient:
    client = TftpUploadClient(host="127.0.0.1", port=tftp_port, **kwargs)

    def target() -> None:
        try:
            result["stats"] = client.upload(name, data)
            result["data"] = data
        except Exception as exc:  # noqa: BLE001
            result["error"] = repr(exc)
            result["error_packet"] = getattr(client, "error_packet", None)

    thread = threading.Thread(target=target, name=f"wrq-{name[:24]}", daemon=True)
    result["thread"] = thread
    result["client"] = client
    thread.start()
    return client


def wait_client_port(client, timeout: float = 5.0) -> int:
    deadline = time.time() + timeout
    while client.local_port is None and time.time() < deadline:
        time.sleep(0.01)
    assert client.local_port is not None, "客户端未能发送 WRQ"
    return client.local_port


def pattern(seed: int, size: int) -> bytes:
    return bytes(((i * (seed + 7) + ((i >> 3) * seed)) & 0xFF) for i in range(size))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ----------------------------------------------------------------- raw TFTP helpers
def raw_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))
    return sock


def recv_packet(sock: socket.socket, timeout: float = 3.0):
    sock.settimeout(timeout)
    return sock.recvfrom(4096)


def pkt_op(pkt: bytes) -> int:
    return struct.unpack("!H", pkt[:2])[0]


def expect_ack(sock: socket.socket, block: int, timeout: float = 4.0) -> bytes:
    """读到并校验块号 block 的 ACK；遇到 ERROR 直接抛断言。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        pkt, _ = recv_packet(sock, max(0.05, deadline - time.time()))
        op = pkt_op(pkt)
        if op == OP_ERROR:
            code = struct.unpack("!H", pkt[2:4])[0] if len(pkt) >= 4 else -1
            msg = pkt[4:].split(b"\x00", 1)[0].decode("utf-8", "replace")
            raise AssertionError(f"等待 ACK {block} 时收到 ERROR code={code} msg={msg}")
        if op == OP_ACK and len(pkt) >= 4:
            ack_block = struct.unpack("!H", pkt[2:4])[0]
            if ack_block == block:
                return pkt
    raise AssertionError(f"等待 ACK 块 {block} 超时")


def expect_error(sock: socket.socket, timeout: float = 4.0) -> tuple[int, str]:
    pkt, _ = recv_packet(sock, timeout)
    op = pkt_op(pkt)
    assert op == OP_ERROR, f"期望 ERROR 报文，实际 opcode={op} pkt={pkt!r}"
    code = struct.unpack("!H", pkt[2:4])[0] if len(pkt) >= 4 else 0
    msg = pkt[4:].split(b"\x00", 1)[0].decode("utf-8", "replace")
    return code, msg


def raw_wrq(sock: socket.socket, port: int, name: str) -> None:
    sock.sendto(build_wrq(name), ("127.0.0.1", port))


def raw_send_data(sock: socket.socket, port: int, block: int, payload: bytes) -> None:
    sock.sendto(build_data(block, payload), ("127.0.0.1", port))


def upload_raw_holder(port: int, name: str, data: bytes, *, pause_before_tail: bool = True,
                      stall_after_blocks: int | None = None):
    """发 WRQ 并把所有满块发完、ACK 收齐后停住（用于占住暂存额度/制造在途会话）。

    返回 (sock, port_num, sent_blocks)；调用方稍后用 finish_holder 收尾。
    """
    sock = raw_socket()
    local_port = sock.getsockname()[1]
    raw_wrq(sock, port, name)
    expect_ack(sock, 0)
    blocks = [data[i:i + 512] for i in range(0, len(data), 512)]
    sent = 0
    for i, payload in enumerate(blocks, start=1):
        raw_send_data(sock, port, i, payload)
        expect_ack(sock, i)
        sent = i
        if stall_after_blocks is not None and i >= stall_after_blocks:
            return sock, local_port, sent
    if pause_before_tail and len(data) % 512 == 0:
        # 满块已全部 ACK，停在空尾块之前。
        return sock, local_port, sent
    # 非整块：最后一个短块就是终止块，发完即完成。
    if blocks and len(blocks[-1]) < 512:
        return sock, local_port, sent
    return sock, local_port, sent


def finish_holder(sock: socket.socket, port: int, name: str, data: bytes, sent_blocks: int) -> None:
    """从停住的位置补发终止块（整块文件的 0 字节空尾）并等最后 ACK。"""
    if len(data) % 512 == 0:
        tail_block = sent_blocks + 1
        raw_send_data(sock, port, tail_block, b"")
        expect_ack(sock, tail_block)


class _FakeTftpServer:
    """收集 WriteSession 发出的报文/ERROR，无需真实 UDP 套接字。"""

    def __init__(self) -> None:
        self.errors: list[tuple[int, str]] = []
        self.sent: list[bytes] = []

    def send_to(self, packet: bytes, addr) -> None:
        self.sent.append(packet)

    def send_tftp_error(self, addr, code: int, message: str) -> None:
        self.errors.append((code, message))
        self.sent.append(
            struct.pack("!HH", OP_ERROR, code) + message.encode("utf-8", "replace") + b"\x00"
        )


class _BrokenWriteFile:
    """包装真实暂存句柄，使 write 一律抛 OSError（模拟磁盘写失败）。"""

    def __init__(self, real) -> None:
        self._real = real

    def write(self, payload: bytes) -> int:
        raise OSError("injected disk write failure (EIO)")

    def flush(self) -> None:
        return None

    def close(self) -> None:
        try:
            self._real.close()
        except OSError:
            pass


async def _write_failure_checks(tmp_root: Path, R) -> None:
    LOG("\n[L9] 写盘失败注入（白盒）：写块失败/提交失败都清理并释放，原单可重传")
    wdir = tmp_root / "data-writefail"
    settings = Settings(data_dir=str(wdir), tftp_port=0, log_idle_timeout=30.0)
    store = LogOrderStore(wdir, max_limit=1024 * 1024)
    quota = StagingQuota(1024 * 1024)
    addr = ("127.0.0.1", 40001)

    # 9a：DATA 块写入暂存时抛 OSError。
    oa = store.create_order(max_bytes=4096, order_id="lo-writefail-a")
    real_f = store.open_staging(oa)
    fake_srv = _FakeTftpServer()
    sess = WriteSession(
        transfer_id="wt-wf-a", client_addr=addr, order=oa, settings=settings,
        server=fake_srv, log_store=store, quota=quota,
        staging_file=_BrokenWriteFile(real_f), staging_path=store.staging_path(oa),
    )
    sess.start()
    try:
        sess.handle_datagram(build_data(1, b"x" * 512), addr)
        R(sess.status == "failed" and "写盘失败" in (sess.error or ""),
          "9a 块写入抛 OSError -> 会话 failed 且记录写盘失败", sess.error or "")
        R(oa.status == "failed" and "写盘失败" in (oa.error or ""), "9a 订单置 failed")
        R(not store.staging_path(oa).exists(), "9a 未完成暂存文件已删除")
        R(quota.used_bytes == 0 and quota.active_receives == 0,
          "9a 额度字节与并发计数释放", json.dumps(quota.snapshot()))
        R(any(code == ERR_DISK_FULL for code, _m in fake_srv.errors),
          "9a 向客户端回 TFTP ERROR code=3", str(fake_srv.errors))

        # 同一原单立即用真实写盘重传成功（覆盖“写盘失败后原单可重传”）。
        real_f2 = store.open_staging(oa)
        sess2 = WriteSession(
            transfer_id="wt-wf-a2", client_addr=addr, order=oa, settings=settings,
            server=_FakeTftpServer(), log_store=store, quota=quota,
            staging_file=real_f2, staging_path=store.staging_path(oa),
        )
        sess2.start()
        try:
            sess2.handle_datagram(build_data(1, b"hello-writefail"), addr)
            R(sess2.status == "completed", "9a 原单重新接收（真实写盘）completed", sess2.error or "")
            R(oa.status == "completed" and store.final_path(oa).exists(),
              "9a 原单重传后订单 completed、正式日志就位")
            R(store.final_path(oa).read_bytes() == b"hello-writefail", "9a 重传内容正确")
            R(quota.used_bytes == 0, "9a 重传完成后额度释放")
        finally:
            sess2.cancel()
    finally:
        sess.cancel()

    # 9b：终止块已写好，但 fsync/原子提交阶段失败。
    ob = store.create_order(max_bytes=4096, order_id="lo-writefail-b")
    real_fb = store.open_staging(ob)
    orig_commit = store.commit_completed

    def boom(*_args, **_kwargs):
        raise OSError("injected commit failure")

    store.commit_completed = boom  # type: ignore[method-assign]
    fake_srv_b = _FakeTftpServer()
    sessb = WriteSession(
        transfer_id="wt-wf-b", client_addr=addr, order=ob, settings=settings,
        server=fake_srv_b, log_store=store, quota=quota,
        staging_file=real_fb, staging_path=store.staging_path(ob),
    )
    sessb.start()
    try:
        sessb.handle_datagram(build_data(1, b"abc"), addr)  # 3B 短块即终止块
        R(sessb.status == "failed" and "提交失败" in (sessb.error or ""),
          "9b 提交阶段失败 -> 会话 failed", sessb.error or "")
        R(not store.staging_path(ob).exists() and not store.final_path(ob).exists(),
          "9b 失败后无暂存、无正式半成品")
        R(quota.used_bytes == 0, "9b 额度释放")
        R(any(code == ERR_DISK_FULL for code, _ in fake_srv_b.errors),
          "9b 向客户端回 TFTP ERROR code=3")
    finally:
        sessb.cancel()
        store.commit_completed = orig_commit  # type: ignore[method-assign]


def main() -> int:
    report = Report()
    R = report.check
    tmp_root = Path(tempfile.mkdtemp(prefix="tftp-verify-logs-"))
    LOG(f"[setup] 临时数据目录：{tmp_root}")

    # 服务 A：主功能/并发/丢 ACK/隔离/重启；额度宽松，空闲看门狗宽松。
    http_a = free_port("tcp"); tftp_a = free_port("udp")
    data_a = tmp_root / "data-logs-main"
    settings_a = Settings(
        data_dir=str(data_a), http_host="127.0.0.1", http_port=http_a,
        tftp_host="127.0.0.1", tftp_port=tftp_a,
        tftp_timeout=0.3, tftp_max_retries=10,
        log_max_limit=1024 * 1024, log_staging_quota=256 * 1024,
        log_idle_timeout=15.0,
    )
    app_a = create_app(settings_a)
    server_a = UvicornThread(app_a, http_a).start()
    base_a = f"http://127.0.0.1:{http_a}"

    # 服务 B：小共享额度 + 较长空闲（额度/受理/收块拒绝场景）。
    http_b = free_port("tcp"); tftp_b = free_port("udp")
    data_b = tmp_root / "data-logs-quota"
    settings_b = Settings(
        data_dir=str(data_b), http_host="127.0.0.1", http_port=http_b,
        tftp_host="127.0.0.1", tftp_port=tftp_b,
        tftp_timeout=0.25, tftp_max_retries=5,
        log_max_limit=1024 * 1024, log_staging_quota=1536,
        log_idle_timeout=8.0,
    )
    app_b = create_app(settings_b)
    server_b = UvicornThread(app_b, http_b).start()
    base_b = f"http://127.0.0.1:{http_b}"

    # 服务 C：短空闲超时（超时清理 + 原单重传）。
    http_c = free_port("tcp"); tftp_c = free_port("udp")
    data_c = tmp_root / "data-logs-timeout"
    settings_c = Settings(
        data_dir=str(data_c), http_host="127.0.0.1", http_port=http_c,
        tftp_host="127.0.0.1", tftp_port=tftp_c,
        tftp_timeout=0.25, tftp_max_retries=5,
        log_max_limit=1024 * 1024, log_staging_quota=1024 * 1024,
        log_idle_timeout=0.5,
    )
    app_c = create_app(settings_c)
    server_c = UvicornThread(app_c, http_c).start()
    base_c = f"http://127.0.0.1:{http_c}"

    try:
        # =========================================================== L0
        LOG("\n[L0] API 建单与参数校验")
        st, body = http_post_json(base_a, "/api/log-orders", {"max_bytes": 0})
        R(st == 400, "max_bytes=0 被拒 400", f"status={st} body={body}")
        st, body = http_post_json(base_a, "/api/log-orders", {"max_bytes": 1048577})
        R(st == 400 and "1 MiB" in json.dumps(body, ensure_ascii=False),
          "max_bytes=1048577（>1 MiB）被拒 400", f"status={st} body={body}")
        st, body = http_post_json(base_a, "/api/log-orders", {"max_bytes": "512"})
        R(st == 400, "max_bytes 非整数被拒 400", f"status={st} body={body}")
        st, body = http_post_json(base_a, "/api/log-orders", {})
        R(st == 400, "缺少 max_bytes 被拒 400", f"status={st} body={body}")

        st, body = http_post_json(base_a, "/api/log-orders",
                                  {"max_bytes": 512, "note": "首个核对单"})
        R(st == 201, "合法建单返回 201", f"status={st} body={body}")
        o0 = body["order"]
        R(o0["id"].startswith("lo-") and o0["max_bytes"] == 512 and o0["status"] == "pending",
          "订单 ID/上限/初始状态正确", json.dumps(o0, ensure_ascii=False))
        R(o0["filename"] == f"logs/{o0['id']}.log",
          "返回本单专用文件名 logs/<order_id>.log", o0["filename"])
        R(body["tftp"]["mode"] == "octet" and body["tftp"]["port"] == tftp_a,
          "响应附带 TFTP octet 与端口提示", json.dumps(body.get("tftp"), ensure_ascii=False))
        name0 = o0["filename"]

        st, body = http_post_json(base_a, "/api/log-orders",
                                  {"max_bytes": 1024, "order_id": o0["id"]})
        R(st == 409, "重复 order_id 建单返回 409", f"status={st}")

        _, listing = http_get(base_a, "/api/log-orders")
        R(any(o["id"] == o0["id"] for o in listing["orders"]) and "quota" in listing,
          "订单列表包含新单并附带额度快照")
        _, quota0 = http_get(base_a, "/api/log-quota")
        R(quota0["total_bytes"] == 256 * 1024 and quota0["used_bytes"] == 0
          and quota0["remaining_bytes"] == 256 * 1024,
          "/api/log-quota 回报配置的共享额度且初始占用为 0", json.dumps(quota0))

        st, body = http_get(base_a, f"/api/log-orders/{o0['id']}")
        R(st == 200 and body["order"]["filename"] == name0, "GET 订单详情 200")
        try:
            http_get(base_a, "/api/log-orders/lo-does-not-exist")
            missing = False
        except urllib.error.HTTPError as exc:
            missing = exc.code == 404
        R(missing, "查询不存在的订单返回 404")
        try:
            http_get_bytes(base_a, f"/api/log-orders/{o0['id']}/content")
            early = False
        except urllib.error.HTTPError as exc:
            early = exc.code == 409
        R(early, "未完成订单取回内容返回 409")

        # =========================================================== L1
        LOG("\n[L1] 正常 WRQ：多种大小 + API 取回 + 落盘布局 + 传输记录")
        P1 = pattern(101, 3000)   # 5*512 + 440 短块，末块号 6
        O1 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 4096, "note": "P1 3000"})[1]["order"]
        c1 = TftpUploadClient(host="127.0.0.1", port=tftp_a, socket_timeout=0.5, deadline=20)
        stats1 = c1.upload(O1["filename"], P1)
        p1port = wait_client_port(c1)
        R(stats1["final_block"] == 6 and stats1["data_blocks"] == 6,
          "3000B 切成 6 块（最后 440B 短块，无空尾）", json.dumps({k: stats1[k] for k in ("bytes", "data_blocks", "final_block")}))
        ord1 = wait_order(base_a, O1["id"], "completed")
        st, content1 = http_get_bytes(base_a, f"/api/log-orders/{O1['id']}/content")
        R(st == 200 and content1 == P1, "O1 API 取回内容与 3000B 原文逐字节一致")
        R(ord1["size"] == 3000 and ord1["sha256"] == sha256_hex(P1) and ord1["completed_at"],
          "O1 元数据 size/sha256/completed_at 正确", json.dumps({k: ord1.get(k) for k in ("size", "sha256", "status")}))
        rec1 = find_write_record(base_a, p1port, "completed")
        R(rec1["direction"] == "write" and rec1["order_id"] == O1["id"]
          and rec1["status"] == "completed" and rec1["file_size"] == 3000
          and rec1["blocks_written"] == 6 and rec1["commits"] == 1
          and rec1["duplicate_data_blocks"] == 0 and rec1["final_ack_retransmissions"] == 0,
          "O1 写单传输记录字段完整且无重复/重传", json.dumps(rec1, ensure_ascii=False)[:400])
        R((data_a / "logs" / "orders" / O1["id"] / "log").exists()
          and not (data_a / "logs" / "orders" / O1["id"] / "log.staging").exists(),
          "O1 正式日志落盘且暂存文件已改名消失")
        _, det = http_get(base_a, f"/api/transfers/{rec1['id']}")
        R(det["id"] == rec1["id"] and det["order_id"] == O1["id"], "GET /api/transfers/{wt-id} 返回写单详情")

        P2 = pattern(202, 2048)   # 恰好 4*512 -> 5 块（块5 是 0 字节空尾）
        O2 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 2048, "note": "P2 2048 whole"})[1]["order"]
        c2 = TftpUploadClient(host="127.0.0.1", port=tftp_a, socket_timeout=0.5, deadline=20)
        stats2 = c2.upload(O2["filename"], P2)
        p2port = wait_client_port(c2)
        R(stats2["final_block"] == 5 and stats2["data_blocks"] == 5,
          "2048B 整块日志发出 5 个 DATA（含 0 字节空尾块 5）")
        R(any(b == 5 and n == 0 for b, n, _r in c2.data_sent),
          "客户端确实发送了块 5 的 0 字节空尾")
        wait_order(base_a, O2["id"], "completed")
        rec2 = find_write_record(base_a, p2port, "completed")
        R(rec2["final_block"] == 5 and rec2["blocks_written"] == 5 and rec2["file_size"] == 2048
          and rec2["acked_block"] == 5 and rec2["commits"] == 1,
          "O2 服务端收到空尾块后才完成：final_block=5、5 块写入、2048 字节",
          json.dumps({k: rec2.get(k) for k in ("final_block", "blocks_written", "file_size", "acked_block")}, ensure_ascii=False))
        _, content2 = http_get_bytes(base_a, f"/api/log-orders/{O2['id']}/content")
        R(content2 == P2, "O2 API 取回 2048B 与原文一致")

        P3 = pattern(303, 512)    # 恰好 1*512 -> 块1满 + 块2空尾
        O3 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 512})[1]["order"]
        c3 = TftpUploadClient(host="127.0.0.1", port=tftp_a, deadline=20)
        c3.upload(O3["filename"], P3)
        wait_order(base_a, O3["id"], "completed")
        _, content3 = http_get_bytes(base_a, f"/api/log-orders/{O3['id']}/content")
        rec3 = find_write_record(base_a, wait_client_port(c3), "completed")
        R(content3 == P3 and rec3["final_block"] == 2 and rec3["file_size"] == 512,
          "恰好 512B 日志：满块+空尾块2 收尾，取回一致")

        O4 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 64})[1]["order"]
        c4 = TftpUploadClient(host="127.0.0.1", port=tftp_a, deadline=10)
        stats4 = c4.upload(O4["filename"], b"")
        wait_order(base_a, O4["id"], "completed")
        st4, content4 = http_get_bytes(base_a, f"/api/log-orders/{O4['id']}/content")
        rec4 = find_write_record(base_a, wait_client_port(c4), "completed")
        R(stats4["final_block"] == 1 and stats4["data_blocks"] == 1,
          "0 字节日志只发 1 个 0 字节 DATA 块")
        R(st4 == 200 and content4 == b"" and rec4["file_size"] == 0 and rec4["final_block"] == 1,
          "0 字节日志 completed 且 API 取回空体")

        # =========================================================== L2
        LOG("\n[L2] 末块 ACK 丢失：重传末块仍确认原结果 + 先落盘后 ACK 的顺序证明")
        P5 = pattern(505, 2048)
        fb5 = final_block_number(P5)  # 5（空尾）
        O5 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 2048, "note": "L2 empty-tail ack loss"})[1]["order"]
        order_box5: dict = {}

        def on_ack5(block: int, attempt: int) -> None:
            # 首个“最后 ACK”到达客户端的这一刻，服务端必然已提交（ACK 在提交后发送）；
            # 立即经 API 取回，应能拿到完整 P5。
            if block == fb5 and attempt == 1:
                try:
                    stc, content = http_get_bytes(base_a, f"/api/log-orders/{O5['id']}/content")
                    order_box5.update({"status": stc, "match": content == P5, "len": len(content)})
                except Exception as exc:  # noqa: BLE001
                    order_box5.update({"error": repr(exc)})

        c5 = TftpUploadClient(
            host="127.0.0.1", port=tftp_a, socket_timeout=0.25, deadline=25, max_retries=20,
            ack_filter=lambda b, a: b == fb5 and a == 1, on_ack=on_ack5,
        )
        stats5 = c5.upload(O5["filename"], P5)
        p5port = wait_client_port(c5)
        R(order_box5.get("match") is True,
          "首个末 ACK 到达时 API 已可取回完整日志（最后 ACK 在落盘提交之后才发）",
          json.dumps(order_box5, ensure_ascii=False))
        R((fb5, 2) in c5.acks_received and any(b == fb5 and rt >= 1 for b, _n, rt in c5.data_sent),
          "客户端丢弃首个末 ACK 后超时重传了末块，并收到第 2 个 ACK",
          f"acks={c5.acks_received[-4:]} sent={[s for s in c5.data_sent if s[0] == fb5]}")
        ord5 = wait_order(base_a, O5["id"], "completed")
        _, content5 = http_get_bytes(base_a, f"/api/log-orders/{O5['id']}/content")
        rec5 = find_write_record(base_a, p5port, "completed")
        R(content5 == P5 and ord5["sha256"] == sha256_hex(P5),
          "空尾块场景 ACK 丢失恢复后内容/sha 仍是原日志")
        R(rec5["final_ack_retransmissions"] >= 1 and rec5["duplicate_data_blocks"] >= 1
          and rec5["commits"] == 1 and rec5["file_size"] == 2048,
          "服务端识别末块重传并幂等重发最终 ACK：重确认≥1、重复 DATA≥1、提交仅 1 次、字节数不变",
          json.dumps({k: rec5.get(k) for k in ("final_ack_retransmissions", "duplicate_data_blocks", "commits", "file_size")}))

        P6 = pattern(606, 1500)   # 末块号 3，负载 472B（非空短块）
        fb6 = final_block_number(P6)  # 3
        O6 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 2000, "note": "L2 short-final ack loss"})[1]["order"]
        c6 = TftpUploadClient(
            host="127.0.0.1", port=tftp_a, socket_timeout=0.25, deadline=25, max_retries=20,
            ack_filter=lambda b, a: b == fb6 and a == 1,
        )
        stats6 = c6.upload(O6["filename"], P6)
        p6port = wait_client_port(c6)
        wait_order(base_a, O6["id"], "completed")
        _, content6 = http_get_bytes(base_a, f"/api/log-orders/{O6['id']}/content")
        rec6 = find_write_record(base_a, p6port, "completed")
        R(content6 == P6 and len(content6) == 1500,
          "1500B 短末块（472B）ACK 丢失后重传：重复块未被二次写入，内容逐字节一致",
          f"len={len(content6)}")
        R(rec6["duplicate_data_blocks"] >= 1 and rec6["final_ack_retransmissions"] >= 1
          and rec6["commits"] == 1 and rec6["file_size"] == 1500
          and rec6["sha256"] == sha256_hex(P6),
          "O6 服务端统计证明幂等：size=1500 而非 1972，sha 不变，只提交一次",
          json.dumps({k: rec6.get(k) for k in ("duplicate_data_blocks", "final_ack_retransmissions", "commits", "file_size", "sha256")}))

        # =========================================================== L3
        LOG("\n[L3] 重复 DATA 不重复写入 + 每单同时只收一笔")
        P7 = pattern(707, 1200)   # 512+512+176，块3 短末
        O7 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 4096})[1]["order"]
        s7 = raw_socket()
        p7port = s7.getsockname()[1]
        try:
            raw_wrq(s7, tftp_a, O7["filename"])
            expect_ack(s7, 0)
            raw_send_data(s7, tftp_a, 1, P7[0:512])
            expect_ack(s7, 1)
            # 中间块 1 重复发送一次：服务端应重发 ACK1 且不重复写。
            raw_send_data(s7, tftp_a, 1, P7[0:512])
            expect_ack(s7, 1)
            raw_send_data(s7, tftp_a, 2, P7[512:1024])
            expect_ack(s7, 2)
            raw_send_data(s7, tftp_a, 3, P7[1024:1200])
            expect_ack(s7, 3)
        finally:
            s7.close()
        ord7 = wait_order(base_a, O7["id"], "completed")
        _, content7 = http_get_bytes(base_a, f"/api/log-orders/{O7['id']}/content")
        rec7 = find_write_record(base_a, p7port, "completed")
        R(content7 == P7 and ord7["size"] == 1200,
          "中间块重复 DATA 后日志仍为 1200B 且内容一致（重复不重复写）")
        R(rec7["duplicate_data_blocks"] >= 1 and rec7["blocks_written"] == 3 and rec7["commits"] == 1,
          "O7 记录 duplicate_data≥1、唯一写入 3 块、提交 1 次",
          json.dumps({k: rec7.get(k) for k in ("duplicate_data_blocks", "blocks_written", "commits")}))

        O8 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 4096, "note": "one-at-a-time"})[1]["order"]
        P8 = pattern(808, 1200)
        sx = raw_socket()
        px_port = sx.getsockname()[1]
        sy = raw_socket()
        try:
            raw_wrq(sx, tftp_a, O8["filename"])
            expect_ack(sx, 0)
            # 同地址重复 WRQ（模拟 ACK0 丢失重发）：应幂等再回 ACK0。
            raw_wrq(sx, tftp_a, O8["filename"])
            expect_ack(sx, 0)
            raw_send_data(sx, tftp_a, 1, P8[0:512])
            expect_ack(sx, 1)
            # 另一客户端地址对同一单发起 WRQ：必须被拒。
            raw_wrq(sy, tftp_a, O8["filename"])
            code_y, msg_y = expect_error(sy, timeout=4)
            R(code_y == ERR_ACCESS_VIOLATION,
              "同一订单已有在途接收时，异地址 WRQ 收到 TFTP ERROR code=2",
              f"code={code_y} msg={msg_y}")
            # 原客户端继续完成。
            raw_send_data(sx, tftp_a, 2, P8[512:1024])
            expect_ack(sx, 2)
            raw_send_data(sx, tftp_a, 3, P8[1024:1200])
            expect_ack(sx, 3)
        finally:
            sx.close(); sy.close()
        wait_order(base_a, O8["id"], "completed")
        _, content8 = http_get_bytes(base_a, f"/api/log-orders/{O8['id']}/content")
        R(content8 == P8, "被异地址抢单拒绝不影响原接收完成，O8 内容一致")

        # =========================================================== L4
        LOG("\n[L4] 超过 API 填写上限 -> 收块拒绝、清理、释放额度、原单重传")
        O9 = http_post_json(base_b, "/api/log-orders", {"max_bytes": 512, "note": "limit 512"})[1]["order"]
        big = pattern(909, 2048)
        box9: dict = {}
        c9 = start_upload(tftp_port=tftp_b, name=O9["filename"], data=big, result=box9,
                          socket_timeout=0.3, deadline=15, max_retries=5)
        p9port = wait_client_port(c9)
        box9["thread"].join(timeout=20)
        R("error" in box9 and "ERROR" in box9["error"] and "code=2" in (box9.get("error_packet") or box9["error"]),
          "超上限上传在收块时收到 TFTP ERROR code=2",
          f"error={box9.get('error')} packet={box9.get('error_packet')}")
        ord9f = wait_order(base_b, O9["id"], "failed", timeout=10)
        R("上限" in (ord9f.get("error") or "") or "max_bytes" in (ord9f.get("error") or ""),
          "O9 订单记为 failed 且原因含接收上限", f"error={ord9f.get('error')}")
        R(not (data_b / "logs" / "orders" / O9["id"] / "log.staging").exists(),
          "超限后未完成暂存文件已清除")
        _, qb1 = http_get(base_b, "/api/log-quota")
        R(qb1["used_bytes"] == 0 and qb1["active_receives"] == 0,
          "失败后共享暂存额度与并发计数已释放", json.dumps(qb1))
        rec9f = find_write_record(base_b, p9port, "failed")
        R(rec9f["status"] == "failed" and rec9f["error"], "传输记录保留 O9 失败笔及原因")

        # 原单重传合规日志：恰好 512B（=上限，且为整块 -> 空尾块收尾）。
        P9ok = pattern(910, 512)
        c9b = TftpUploadClient(host="127.0.0.1", port=tftp_b, socket_timeout=0.5, deadline=15)
        c9b.upload(O9["filename"], P9ok)
        ord9ok = wait_order(base_b, O9["id"], "completed")
        _, content9 = http_get_bytes(base_b, f"/api/log-orders/{O9['id']}/content")
        rec9ok = find_write_record(base_b, wait_client_port(c9b), "completed")
        R(content9 == P9ok and ord9ok["size"] == 512 and rec9ok["final_block"] == 2,
          "原单 O9 以恰好上限的 512B 日志重传成功（空尾块收尾）并可取回")
        R((data_b / "logs" / "orders" / O9["id"] / "log").exists(), "O9 正式日志已落盘")

        # =========================================================== L5
        LOG("\n[L5] 接收空闲超时 -> 清理；原单可重传")
        O10 = http_post_json(base_c, "/api/log-orders", {"max_bytes": 4096})[1]["order"]
        sz = raw_socket()
        pzport = sz.getsockname()[1]
        raw_wrq(sz, tftp_c, O10["filename"])
        expect_ack(sz, 0)
        raw_send_data(sz, tftp_c, 1, pattern(1010, 512))
        expect_ack(sz, 1)
        # 此后不再发任何 DATA，模拟引导端掉线（套接字先保留，稍后关闭）。
        ord10f = wait_order(base_c, O10["id"], "failed", timeout=12)
        R("超时" in (ord10f.get("error") or ""), "空闲 0.5s 后 O10 被看门狗记为 failed（原因含超时）",
          f"error={ord10f.get('error')}")
        R(not (data_c / "logs" / "orders" / O10["id"] / "log.staging").exists(),
          "超时后暂存内容已清除")
        _, qc1 = http_get(base_c, "/api/log-quota")
        R(qc1["used_bytes"] == 0 and qc1["active_receives"] == 0, "超时释放暂存额度")
        find_write_record(base_c, pzport, "failed")
        sz.close()

        P10 = pattern(1011, 1000)
        c10 = TftpUploadClient(host="127.0.0.1", port=tftp_c, socket_timeout=0.5, deadline=15)
        c10.upload(O10["filename"], P10)
        wait_order(base_c, O10["id"], "completed")
        _, content10 = http_get_bytes(base_c, f"/api/log-orders/{O10['id']}/content")
        R(content10 == P10, "超时的原单 O10 重新 WRQ 1000B 日志成功并逐字节取回")

        # =========================================================== L6
        LOG("\n[L6] 共享暂存额度：收块拒绝 + 受理拒绝 + 释放 + 被拒单重传")
        # 6a：HA 占 1024B（1024B 整块日志停在空尾前），HB 收下 512 后第二块超额。
        QA = http_post_json(base_b, "/api/log-orders", {"max_bytes": 4096, "note": "quota holder A"})[1]["order"]
        PA = pattern(61, 1024)
        ha = raw_socket()
        ha_port = ha.getsockname()[1]
        raw_wrq(ha, tftp_b, QA["filename"]); expect_ack(ha, 0)
        for i in range(1, 3):
            raw_send_data(ha, tftp_b, i, PA[(i - 1) * 512:i * 512]); expect_ack(ha, i)
        _, q6a = http_get(base_b, "/api/log-quota")
        R(q6a["used_bytes"] == 1024 and q6a["active_receives"] == 1,
          "HA 暂存 1024B 已计入共享额度", json.dumps(q6a))

        QB = http_post_json(base_b, "/api/log-orders", {"max_bytes": 4096, "note": "quota victim B"})[1]["order"]
        hb = raw_socket()
        hb_port = hb.getsockname()[1]
        try:
            raw_wrq(hb, tftp_b, QB["filename"]); expect_ack(hb, 0)   # 剩余 512 -> 受理通过
            raw_send_data(hb, tftp_b, 1, b"B" * 512); expect_ack(hb, 1)  # 占用到 1536
            raw_send_data(hb, tftp_b, 2, b"B" * 512)                    # 再 512 -> 超额
            code_b, msg_b = expect_error(hb, timeout=4)
            R(code_b == ERR_DISK_FULL and ("额度" in msg_b or "quota" in msg_b.lower()),
              "HB 第二块触发共享额度上限：收块时收到 ERROR code=3", f"code={code_b} msg={msg_b}")
        finally:
            hb.close()
        ordqb = wait_order(base_b, QB["id"], "failed", timeout=10)
        R("额度" in (ordqb.get("error") or ""), "QB 订单 failed 且原因是暂存额度不足",
          f"error={ordqb.get('error')}")
        _, q6b = http_get(base_b, "/api/log-quota")
        R(q6b["used_bytes"] == 1024 and q6b["active_receives"] == 1,
          "HB 失败释放其 512B；HA 的 1024B 仍占用（互不影响）", json.dumps(q6b))

        # HA 补发空尾完成，额度全部释放。
        raw_send_data(ha, tftp_b, 3, b""); expect_ack(ha, 3)
        wait_order(base_b, QA["id"], "completed")
        _, ca = http_get_bytes(base_b, f"/api/log-orders/{QA['id']}/content")
        R(ca == PA, "HA 在额度竞争中仍完整完成（1024B 空尾收尾）")
        ha.close()
        _, q6c = http_get(base_b, "/api/log-quota")
        R(q6c["used_bytes"] == 0 and q6c["active_receives"] == 0, "HA 完成后释放全部暂存额度")

        # QB 原单在额度空闲后重传成功。
        cqb = TftpUploadClient(host="127.0.0.1", port=tftp_b, deadline=15)
        Pqb = pattern(620, 333)
        cqb.upload(QB["filename"], Pqb)
        wait_order(base_b, QB["id"], "completed")
        _, cqb_content = http_get_bytes(base_b, f"/api/log-orders/{QB['id']}/content")
        R(cqb_content == Pqb, "额度被拒的 QB 原单在额度释放后重传成功")

        # 6b：HC 占满 1536B；HD 的 WRQ 在受理点即被拒（额度剩余 0）。
        QE = http_post_json(base_b, "/api/log-orders", {"max_bytes": 4096, "note": "quota holder E"})[1]["order"]
        PE = pattern(62, 1536)
        he = raw_socket()
        raw_wrq(he, tftp_b, QE["filename"]); expect_ack(he, 0)
        for i in range(1, 4):
            raw_send_data(he, tftp_b, i, PE[(i - 1) * 512:i * 512]); expect_ack(he, i)
        _, q6d = http_get(base_b, "/api/log-quota")
        R(q6d["used_bytes"] == 1536, "HE 占满 1536B 共享额度", json.dumps(q6d))

        QF = http_post_json(base_b, "/api/log-orders", {"max_bytes": 4096, "note": "quota reject at accept"})[1]["order"]
        hf = raw_socket()
        try:
            raw_wrq(hf, tftp_b, QF["filename"])
            code_f, msg_f = expect_error(hf, timeout=4)
            R(code_f == ERR_DISK_FULL, "额度为 0 时新 WRQ 在受理点即被拒 ERROR code=3",
              f"code={code_f} msg={msg_f}")
        finally:
            hf.close()
        qf_order = http_get(base_b, f"/api/log-orders/{QF['id']}")[1]["order"]
        R(qf_order["status"] == "pending", "受理被拒的 QF 仍为 pending（未创建会话、可稍后重试）",
          qf_order["status"])

        raw_send_data(he, tftp_b, 4, b""); expect_ack(he, 4)
        wait_order(base_b, QE["id"], "completed")
        _, ce = http_get_bytes(base_b, f"/api/log-orders/{QE['id']}/content")
        he.close()
        _, q6e = http_get(base_b, "/api/log-quota")
        R(ce == PE and q6e["used_bytes"] == 0, "HE 完成取回一致且额度归零")

        # =========================================================== L7
        LOG("\n[L7] 并发接收 4 笔 + 失败隔离（RRQ 引导下载 / HTTP 版本上传不受影响）")
        BOOT = pattern(77, 3000)
        st, body = multipart_upload(base_a, filename="iso-boot.bin", content=BOOT, fields={
            "version_id": "iso-boot", "tftp_name": "boot.bin", "activate": "true",
            "note": "isolation boot",
        })
        R(st == 201 and body["version"]["id"] == "iso-boot", "隔离测试：上传并激活引导版本 iso-boot", f"status={st}")

        conc_payloads = [pattern(700 + i, size) for i, size in enumerate((3000, 2048, 512, 1234))]
        conc_orders = []
        boxes = []
        for i, payload in enumerate(conc_payloads):
            o = http_post_json(base_a, "/api/log-orders",
                               {"max_bytes": 65536, "note": f"concurrency {i}"})[1]["order"]
            conc_orders.append(o)
            box: dict = {}
            cli = start_upload(tftp_port=tftp_a, name=o["filename"], data=payload, result=box,
                               socket_timeout=0.5, deadline=30, max_retries=10)
            wait_client_port(cli)
            boxes.append(box)
        for box in boxes:
            box["thread"].join(timeout=40)
        conc_ok = all("error" not in b and b.get("data") == p for b, p in zip(boxes, conc_payloads))
        R(conc_ok, "4 笔 WRQ 并发接收全部成功且内容各自一致",
          "; ".join(b.get("error", "") for b in boxes if "error" in b))
        for o, p in zip(conc_orders, conc_payloads):
            ordn = wait_order(base_a, o["id"], "completed", timeout=20)
            _, got = http_get_bytes(base_a, f"/api/log-orders/{o['id']}/content")
            R(ordn["size"] == len(p) and got == p, f"并发单 {o['id']}（{len(p)}B）API 取回一致")

        # 一笔必失败的小上限单，与引导下载、版本上传同时发生。
        OFAIL = http_post_json(base_a, "/api/log-orders", {"max_bytes": 100, "note": "isolation fail"})[1]["order"]
        fail_box: dict = {}
        fail_cli = start_upload(tftp_port=tftp_a, name=OFAIL["filename"], data=b"F" * 500,
                                result=fail_box, socket_timeout=0.3, deadline=15)
        wait_client_port(fail_cli)

        dl_box: dict = {}
        dl_client = TftpClient(host="127.0.0.1", port=tftp_a, deadline=20, linger=0.3)

        def dl_target() -> None:
            try:
                dl_box["data"] = dl_client.download("boot.bin")
            except Exception as exc:  # noqa: BLE001
                dl_box["error"] = repr(exc)

        dl_thread = threading.Thread(target=dl_target, name="iso-rrq", daemon=True)
        dl_thread.start()
        wait_client_port(dl_client)

        st, body = multipart_upload(base_a, filename="iso-extra.bin", content=b"extra-boot-image", fields={
            "version_id": "iso-extra", "tftp_name": "extra.bin",
        })
        R(st == 201 and body["version"]["id"] == "iso-extra", "失败发生时 HTTP 版本上传仍 201 成功",
          f"status={st} body={body}")

        fail_box["thread"].join(timeout=20)
        dl_thread.join(timeout=30)
        R("error" in fail_box and "code=2" in (fail_box.get("error_packet") or fail_box["error"]),
          "超限日志单按预期失败（ERROR code=2）", f"fail={fail_box.get('error')}")
        wait_order(base_a, OFAIL["id"], "failed", timeout=10)
        R("error" not in dl_box and dl_box.get("data") == BOOT,
          "同一 UDP 服务上的引导 RRQ 下载不受日志失败影响，内容与 iso-boot 一致",
          f"dl_error={dl_box.get('error')} len={len(dl_box.get('data', b''))}")
        rrdl = find_record_safe(base_a, dl_client.local_port)
        R(rrdl is not None and rrdl["status"] == "completed" and rrdl["version_id"] == "iso-boot",
          "RRQ 下载记录 completed 且钉住 iso-boot")

        _, failed_transfers = http_get(base_a, "/api/transfers?status=failed")
        R(any(t.get("direction") == "write" and t.get("order_id") == OFAIL["id"]
              for t in failed_transfers["transfers"]),
          "/api/transfers?status=failed 保留该失败写单记录（不影响其他传输）")

        # 失败单按更小日志重传成功。
        cfail = TftpUploadClient(host="127.0.0.1", port=tftp_a, deadline=15)
        cfail.upload(OFAIL["filename"], b"ok-log-after-failure\n")
        wait_order(base_a, OFAIL["id"], "completed")
        _, cfail_content = http_get_bytes(base_a, f"/api/log-orders/{OFAIL['id']}/content")
        R(cfail_content == b"ok-log-after-failure\n", "隔离测试中失败的原单缩为合规日志后重传成功")
        _, qa_after = http_get(base_a, "/api/log-quota")
        R(qa_after["used_bytes"] == 0 and qa_after["active_receives"] == 0,
          "全部完成/失败后服务 A 暂存额度归零")

        # =========================================================== L8
        LOG("\n[L8] 原卷重启持久化 + 已完成不可覆盖 + 随仓库示例脚本 + 重启后 RRQ")
        OR1 = http_post_json(base_a, "/api/log-orders", {"max_bytes": 4096, "note": "restart survivor"})[1]["order"]
        PR1 = pattern(88, 2500)
        cr1 = TftpUploadClient(host="127.0.0.1", port=tftp_a, deadline=20)
        cr1.upload(OR1["filename"], PR1)
        wait_order(base_a, OR1["id"], "completed")
        oid_restart = OR1["id"]
        name_restart = OR1["filename"]

        server_a.stop()
        app_a2 = create_app(settings_a)
        server_a2 = UvicornThread(app_a2, http_a).start()
        base_a2 = f"http://127.0.0.1:{http_a}"
        try:
            _, orders_after = http_get(base_a2, "/api/log-orders")
            ids_after = {o["id"] for o in orders_after["orders"]}
            R({O1["id"], O2["id"], O5["id"], O6["id"], O8["id"], OR1["id"], OFAIL["id"]} <= ids_after,
              "重启后全部订单元数据仍在原卷", f"订单数={len(ids_after)}")
            ord_r = wait_order(base_a2, oid_restart, "completed", timeout=10)
            R(ord_r["size"] == 2500 and ord_r["sha256"] == sha256_hex(PR1),
              "重启后 survivor 订单仍为 completed 且 sha 正确")
            _, content_r = http_get_bytes(base_a2, f"/api/log-orders/{oid_restart}/content")
            R(content_r == PR1, "重启后经 API 仍可逐字节取回原日志（原卷持久化）")
            _, content_o2 = http_get_bytes(base_a2, f"/api/log-orders/{O2['id']}/content")
            R(content_o2 == P2, "重启后早先的 2048B 日志同样可取回")

            # 已完成单不可覆盖：再发 WRQ 必须收到 code=6。
            cover = TftpUploadClient(host="127.0.0.1", port=tftp_a, socket_timeout=0.5, deadline=10)
            cover_error = None
            try:
                cover.upload(name_restart, b"overwrite-attempt")
            except Exception as exc:  # noqa: BLE001
                cover_error = repr(exc) + " | packet=" + str(getattr(cover, "error_packet", None))
            R(cover_error is not None and "code=6" in cover_error,
              "对已完成订单重新 WRQ 被拒 TFTP ERROR code=6（日志不可覆盖）", f"err={cover_error}")
            _, content_after_cover = http_get_bytes(base_a2, f"/api/log-orders/{oid_restart}/content")
            R(content_after_cover == PR1, "覆盖尝试后原日志内容仍为原始 2500B")

            staging_left = list((data_a / "logs").rglob("log.staging"))
            R(not staging_left, "重启后卷上无残留 log.staging", str(staging_left))

            # 随仓库提供的端到端示例脚本（API 建单 + WRQ + API 取回比对）。
            sample_file = tmp_root / "example-log.bin"
            sample_payload = pattern(99, 1234)
            sample_file.write_bytes(sample_payload)
            proc = subprocess.run(
                [str(ROOT / "examples" / "log_order.sh"), str(sample_file), "1234", "verify_logs example"],
                env={**os.environ, "BASE_URL": base_a2, "TFTP_HOST": "127.0.0.1", "TFTP_PORT": str(tftp_a)},
                capture_output=True, text=True, timeout=90,
            )
            R(proc.returncode == 0 and "逐字节一致" in proc.stdout,
              "examples/log_order.sh 端到端跑通（建单/WRQ/API 取回比对）",
              f"rc={proc.returncode}\nSTDOUT tail={proc.stdout[-800:]}\nSTDERR tail={proc.stderr[-800:]}")

            # 重启后引导下载仍正常（active 指针与版本文件持久化）。
            cboot = TftpClient(host="127.0.0.1", port=tftp_a, deadline=15, linger=0.3)
            boot_after = cboot.download("boot.bin")
            R(boot_after == BOOT, "重启后 RRQ 引导下载仍返回 iso-boot 的 3000B 内容")
        finally:
            server_a2.stop()

        # L9 不依赖网络服务，直接在独立事件循环里白盒注入写盘/提交失败。
        asyncio.run(_write_failure_checks(tmp_root, R))

    finally:
        LOG("\n[teardown] 停止测试服务")
        server_a.stop()
        server_b.stop()
        server_c.stop()

    LOG("\n" + "=" * 64)
    LOG(f"日志回传核对完成：{report.passed} 项通过，{len(report.failed)} 项失败")
    if report.failed:
        LOG("失败项：" + "; ".join(report.failed))
        return 1
    LOG("日志 WRQ 回传全部关键行为核对通过 ✅")
    return 0


def find_record_safe(base: str, client_port: int):
    try:
        _, data = http_get(base, "/api/transfers")
    except Exception:  # noqa: BLE001
        return None
    for rec in data["transfers"]:
        if rec["client"]["port"] == client_port and rec.get("direction") != "write":
            return rec
    return None


if __name__ == "__main__":
    os.chdir(ROOT)
    raise SystemExit(main())
