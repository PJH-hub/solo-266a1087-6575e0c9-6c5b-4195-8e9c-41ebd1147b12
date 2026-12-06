"""诊断日志接收单（Log Order）存储与并发暂存额度。

业务流程（与需求逐条对应）::

    运维 --API POST /api/log-orders {max_bytes<=1MiB}--> 得到本单专用文件名
    裸机引导环境 --TFTP WRQ octet <filename>--> 同一个 UDP 服务接收
    服务按 512 字节块收 DATA，停等 ACK；整块大小的日志必须再收 0 字节空尾块
    完整落盘 + meta 原子提交（API 立即可取回）后才发最后 ACK
    客户端重传末块（末 ACK 丢失）时按块号幂等重发原 ACK，不重复写入

本地卷布局（DATA_DIR，容器中为命名卷 /data）::

    <DATA_DIR>/logs/orders/<order_id>/
        meta.json        # 接收单元数据与状态（pending/receiving/completed/failed）
        log              # 已完成的正式日志（不可覆盖；API /content 读它）
        log.staging      # 接收中的暂存文件（完成时原子 rename 为 log；失败/超时删除）

语义约束：
- 每个接收单同时只允许一笔在途 WRQ（由 TftpServer 的 order->session 映射保证）；
- 已 completed 的单拒绝新 WRQ（TFTP ERROR code=6），正式日志不可覆盖；
- 超时 / 超本单上限 / 共享额度不足 / 写盘失败都会删除 log.staging 并把单置 failed，
  额度随即释放，同一 order_id / filename 可重新 WRQ；
- 进程重启后从磁盘恢复全部订单；有 log 且 meta=completed 的单仍可经 API 取回，
  其余单回到可重传状态（启动时清理残留 log.staging）。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .storage import utc_now_iso

# 自动生成的 ID 形如 lo-<12hex>；自定义 ID 沿用版本 ID 的字符规则。
ORDER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

STATUS_PENDING = "pending"        # 已建单，尚无在途接收（失败后也回到可重传语义）
STATUS_RECEIVING = "receiving"    # WRQ 已受理，正在收块
STATUS_COMPLETED = "completed"    # 日志已完整落盘且 API 可取回
STATUS_FAILED = "failed"          # 超时/超额/额度/写盘失败；未完成内容已清理，原单可重传


class LogOrderError(Exception):
    """日志单存储基础异常。"""


class LogOrderNotFound(LogOrderError):
    pass


class LogOrderConflict(LogOrderError):
    """订单 ID 冲突或已完成日志不可覆盖。"""


class InvalidLogOrder(LogOrderError):
    pass


class StagingQuotaExceeded(LogOrderError):
    """共享暂存字节额度不足。"""

    def __init__(self, requested: int, used: int, total: int):
        self.requested = requested
        self.used = used
        self.total = total
        super().__init__(
            f"共享暂存额度不足：本次需要 {requested} 字节，"
            f"已用 {used}/{total}（剩余 {max(0, total - used)}）"
        )


@dataclass
class LogOrder:
    id: str
    tftp_filename: str          # WRQ 必须使用的本单专用文件名
    max_bytes: int              # 运维填写的本单接收上限（<= LOG_MAX_LIMIT）
    note: str = ""
    status: str = STATUS_PENDING
    size: int | None = None      # 完成后的实际日志字节数
    sha256: str | None = None
    created_at: str = ""
    updated_at: str = ""
    completed_at: str | None = None
    failed_at: str | None = None
    error: str | None = None
    client: dict[str, Any] | None = None
    dir: str = field(compare=False, default="")

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "filename": self.tftp_filename,
            "max_bytes": self.max_bytes,
            "note": self.note,
            "status": self.status,
            "size": self.size,
            "sha256": self.sha256,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "completed_at": self.completed_at,
            "failed_at": self.failed_at,
            "error": self.error,
            "client": self.client,
        }


class StagingQuota:
    """并发 WRQ 接收共用的暂存字节额度（事件循环单线程内使用，无需锁）。

    记账单位是“当前暂存文件中已写入的字节”。每笔会话按块 charge，
    终态（完成提交或失败清理）时 release 本会话全部 charged 字节。
    """

    def __init__(self, total_bytes: int):
        self.total_bytes = max(0, int(total_bytes))
        self.used_bytes = 0
        self.active_receives = 0

    @property
    def remaining_bytes(self) -> int:
        return max(0, self.total_bytes - self.used_bytes)

    def can_charge(self, n: int) -> bool:
        return self.used_bytes + max(0, n) <= self.total_bytes

    def charge(self, n: int) -> bool:
        """尝试占用 n 字节；成功返回 True 并记账，额度不足返回 False（不记账）。"""
        n = max(0, int(n))
        if self.used_bytes + n > self.total_bytes:
            return False
        self.used_bytes += n
        return True

    def release(self, n: int) -> None:
        self.used_bytes = max(0, self.used_bytes - max(0, int(n)))

    def enter_receive(self) -> None:
        self.active_receives += 1

    def leave_receive(self) -> None:
        self.active_receives = max(0, self.active_receives - 1)

    def snapshot(self) -> dict[str, Any]:
        return {
            "total_bytes": self.total_bytes,
            "used_bytes": self.used_bytes,
            "remaining_bytes": self.remaining_bytes,
            "active_receives": self.active_receives,
        }


class LogOrderStore:
    """日志订单与正式日志的持久化存储。"""

    META_NAME = "meta.json"
    FINAL_NAME = "log"
    STAGING_NAME = "log.staging"

    def __init__(self, data_dir: str | os.PathLike[str], max_limit: int):
        self.data_dir = Path(data_dir)
        self.max_limit = int(max_limit)
        self.logs_dir = self.data_dir / "logs" / "orders"
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self._orders: dict[str, LogOrder] = {}
        # 给可能从同步路由/测试线程访问留一把锁；核心状态仍主要在事件循环线程变更。
        self._lock = threading.RLock()
        self._load()

    # ------------------------------------------------------------------ load
    def _load(self) -> None:
        for odir in sorted(self.logs_dir.glob("*/")):
            meta_path = odir / self.META_NAME
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                continue
            oid = meta.get("id") or odir.name
            final_path = odir / self.FINAL_NAME
            has_final = final_path.exists()
            status = meta.get("status", STATUS_PENDING)
            if has_final:
                # 有正式日志即视为 completed（以磁盘产物为准，防止 meta 写一半）。
                status = STATUS_COMPLETED
                size = int(meta.get("size") or final_path.stat().st_size)
            else:
                # 进程重启后不可能仍有在途 UDP 会话：清理上次残留暂存，回到可重传。
                staging = odir / self.STAGING_NAME
                try:
                    staging.unlink()
                except FileNotFoundError:
                    pass
                if status == STATUS_RECEIVING:
                    status = STATUS_PENDING
                size = meta.get("size")
            order = LogOrder(
                id=oid,
                tftp_filename=meta.get("filename", f"logs/{oid}.log"),
                max_bytes=int(meta.get("max_bytes", self.max_limit)),
                note=meta.get("note", ""),
                status=status,
                size=size,
                sha256=meta.get("sha256"),
                created_at=meta.get("created_at", ""),
                updated_at=meta.get("updated_at", ""),
                completed_at=meta.get("completed_at"),
                failed_at=meta.get("failed_at"),
                error=meta.get("error"),
                client=meta.get("client"),
                dir=str(odir),
            )
            self._orders[oid] = order

    # ----------------------------------------------------------------- query
    def list_orders(self) -> list[LogOrder]:
        with self._lock:
            return sorted(self._orders.values(), key=lambda o: o.created_at)

    def get(self, order_id: str) -> LogOrder | None:
        with self._lock:
            return self._orders.get(order_id)

    def require(self, order_id: str) -> LogOrder:
        order = self.get(order_id)
        if order is None:
            raise LogOrderNotFound(f"日志接收单 {order_id} 不存在")
        return order

    def final_path(self, order: LogOrder) -> Path:
        return Path(order.dir) / self.FINAL_NAME

    def staging_path(self, order: LogOrder) -> Path:
        return Path(order.dir) / self.STAGING_NAME

    def content_path(self, order_id: str) -> Path:
        return self.final_path(self.require(order_id))

    # --------------------------------------------------------------- create
    def create_order(
        self,
        *,
        max_bytes: int,
        note: str = "",
        order_id: str | None = None,
    ) -> LogOrder:
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int):
            raise InvalidLogOrder("max_bytes 必须是整数字节数")
        if max_bytes < 1:
            raise InvalidLogOrder("max_bytes 必须 >= 1 字节")
        if max_bytes > self.max_limit:
            raise InvalidLogOrder(
                f"接收上限 {max_bytes} 超过本服务允许的最大值 {self.max_limit}（1 MiB）"
            )
        oid = (order_id or ("lo-" + uuid.uuid4().hex[:12])).strip()
        if not ORDER_ID_RE.match(oid):
            raise InvalidLogOrder(
                f"order_id 非法：{oid!r}；只允许字母数字及 . _ -，且以字母数字开头，长度 <=64"
            )
        with self._lock:
            if oid in self._orders:
                raise LogOrderConflict(f"日志接收单 {oid} 已存在")
            odir = self.logs_dir / oid
            odir.mkdir(parents=True, exist_ok=False)
            now = utc_now_iso()
            order = LogOrder(
                id=oid,
                tftp_filename=f"logs/{oid}.log",
                max_bytes=max_bytes,
                note=(note or "")[:500],
                status=STATUS_PENDING,
                created_at=now,
                updated_at=now,
                dir=str(odir),
            )
            self._write_meta(order)
            self._orders[oid] = order
            return order

    # ------------------------------------------------------------ transitions
    def mark_receiving(self, order: LogOrder, client: dict[str, Any]) -> None:
        with self._lock:
            order.status = STATUS_RECEIVING
            order.client = client
            order.error = None
            order.updated_at = utc_now_iso()
            self._write_meta(order)

    def open_staging(self, order: LogOrder):
        """打开（截断创建）本单暂存文件，返回二进制句柄。"""
        path = self.staging_path(order)
        # 同一单只允许一笔：截断旧残留（正常路径下失败已删、完成已 rename）。
        return open(path, "wb")  # noqa: SIM115（生命周期由 WriteSession 管理）

    def commit_completed(
        self,
        order: LogOrder,
        *,
        staging_path: Path,
        size: int,
        sha256: str,
        client: dict[str, Any] | None = None,
    ) -> Path:
        """fsync 暂存文件 -> 原子 rename 为正式 log -> 写 completed meta。

        成功返回正式日志路径；此后 API /content 即可取回。
        若正式 log 已存在（已完成单重复提交）抛 LogOrderConflict，保证不可覆盖。
        """
        final = self.final_path(order)
        with self._lock:
            if final.exists():
                raise LogOrderConflict(f"订单 {order.id} 的日志已完成，不可覆盖")
            staging_path = Path(staging_path)
            # 确保数据落盘后再 rename（rename 本身原子，目录项持久性靠目录 fsync）。
            with open(staging_path, "rb+") as f:
                f.flush()
                os.fsync(f.fileno())
            os.replace(staging_path, final)
            self._fsync_dir(final.parent)
            now = utc_now_iso()
            order.status = STATUS_COMPLETED
            order.size = size
            order.sha256 = sha256
            order.completed_at = now
            order.failed_at = None
            order.error = None
            order.updated_at = now
            if client is not None:
                order.client = client
            self._write_meta(order)
            return final

    def mark_failed(self, order: LogOrder, error: str) -> None:
        with self._lock:
            order.status = STATUS_FAILED
            order.error = error[:1000]
            order.failed_at = utc_now_iso()
            order.updated_at = order.failed_at
            self._write_meta(order)

    def discard_staging(self, order: LogOrder) -> None:
        """删除本单未完成暂存内容（幂等）。"""
        staging = self.staging_path(order)
        try:
            staging.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            shutil.rmtree(staging, ignore_errors=True)

    # ------------------------------------------------------------------ meta
    def _write_meta(self, order: LogOrder) -> None:
        meta_path = Path(order.dir) / self.META_NAME
        tmp = meta_path.with_name(self.META_NAME + ".tmp")
        tmp.write_text(
            json.dumps(order.to_dict(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        os.replace(tmp, meta_path)
        self._fsync_dir(Path(order.dir))

    @staticmethod
    def _fsync_dir(path: Path) -> None:
        try:
            fd = os.open(str(path), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)
