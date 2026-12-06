"""FastAPI 入口：版本上传 / 换版 / 传输状态查询，并在同一进程内启动 TFTP 服务。

启动（容器内）：
    uvicorn app.main:app --host 0.0.0.0 --port 8000

本地非 root 调试（TFTP 用高端口）：
    DATA_DIR=./data TFTP_PORT=16969 python -m uvicorn app.main:app --port 8000
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse

from . import __version__
from .config import Settings
from .logs import (
    InvalidLogOrder,
    LogOrderConflict,
    LogOrderNotFound,
    LogOrderStore,
    StagingQuota,
)
from .registry import TransferRegistry
from .storage import (
    InvalidVersionId,
    UploadTooLarge,
    VersionConflict,
    VersionStore,
)
from .tftp import TftpServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("boot-service")

TRUTHY = {"1", "true", "yes", "on", "y", "新"}


def _is_truthy(value: str | bool | None) -> bool:
    if isinstance(value, bool):
        return value
    return (value or "").strip().lower() in TRUTHY


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = VersionStore(settings.data_dir, max_file_size=settings.max_file_size)
        log_store = LogOrderStore(settings.data_dir, max_limit=settings.log_max_limit)
        quota = StagingQuota(settings.log_staging_quota)
        registry = TransferRegistry()
        tftp_server = TftpServer(settings, store, registry, log_store=log_store, quota=quota)
        await tftp_server.start()
        app.state.store = store
        app.state.log_store = log_store
        app.state.log_quota = quota
        app.state.registry = registry
        app.state.tftp = tftp_server
        log.info(
            "服务就绪：HTTP %s:%d，数据卷 %s，当前激活版本 %s；"
            "日志接收单上限 %dB/单，并发暂存额度 %dB",
            settings.http_host, settings.http_port, settings.data_dir,
            store.active_id or "<none>", settings.log_max_limit,
            settings.log_staging_quota,
        )
        try:
            yield
        finally:
            await tftp_server.stop()

    app = FastAPI(
        title="TFTP 裸机引导版本服务",
        version=__version__,
        description=(
            "FastAPI 管理引导文件版本（上传/换版/传输状态），"
            "同进程以 UDP 实现 TFTP octet 读服务。"
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings

    # ----------------------------------------------------------------- health
    @app.get("/healthz", tags=["system"])
    async def healthz(request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        quota: StagingQuota = request.app.state.log_quota
        return {
            "status": "ok",
            "version": __version__,
            "active_version_id": store.active_id,
            "max_file_size_bytes": settings.max_file_size,
            "log_max_limit_bytes": settings.log_max_limit,
            "log_staging_quota": quota.snapshot(),
            "tftp": {"host": settings.tftp_host, "port": settings.tftp_port},
            "http": {"host": settings.http_host, "port": settings.http_port},
        }

    @app.get("/", tags=["system"])
    async def index() -> dict[str, Any]:
        return {
            "service": "tftp-boot-version-server",
            "docs": "/docs",
            "endpoints": [
                "POST /api/versions (multipart 上传新版引导文件)",
                "GET  /api/versions (版本列表)",
                "POST /api/versions/{version_id}/activate (换版)",
                "GET  /api/active (当前选中版本)",
                "POST /api/log-orders (创建诊断日志接收单，填写 max_bytes<=1MiB，返回专用 WRQ 文件名)",
                "GET  /api/log-orders (日志接收单列表)",
                "GET  /api/log-orders/{order_id} (接收单详情/状态)",
                "GET  /api/log-orders/{order_id}/content (取回已完成日志)",
                "GET  /api/log-quota (并发暂存额度占用)",
                "GET  /api/transfers (TFTP 传输列表/状态，含 WRQ 写单)",
                "GET  /api/transfers/{transfer_id} (单笔详情)",
                "UDP  <tftp_port>  TFTP octet RRQ(读引导) / WRQ(回传日志)",
            ],
        }

    # --------------------------------------------------------------- versions
    @app.get("/api/versions", tags=["versions"])
    async def list_versions(request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        active_id = store.active_id
        return {
            "active_version_id": active_id,
            "versions": [
                {**info.to_dict(), "active": info.id == active_id}
                for info in store.list_versions()
            ],
        }

    @app.post("/api/versions", tags=["versions"], status_code=201)
    async def upload_version(
        request: Request,
        file: UploadFile = File(..., description="引导文件；必须严格小于 16 MiB"),
        version_id: str | None = Form(None, description="自定义版本 ID；缺省自动生成"),
        tftp_name: str | None = Form(None, description="TFTP RRQ 匹配的逻辑文件名；默认取上传文件名"),
        note: str = Form(""),
        activate: str = Form("false", description="上传后是否立即换版（true/false）"),
    ) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        try:
            info = store.save_upload(
                filename=file.filename or "boot.bin",
                src=file.file,
                version_id=version_id,
                tftp_name=tftp_name,
                note=note,
            )
        except UploadTooLarge as exc:
            log.info("上传被拒（超过 16 MiB）：%s", exc)
            raise HTTPException(status_code=413, detail=str(exc)) from exc
        except VersionConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except InvalidVersionId as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        became_active = False
        if _is_truthy(activate):
            store.set_active(info.id)
            became_active = True
        log.info(
            "新版本已上传：id=%s name=%s size=%d activate=%s",
            info.id, info.tftp_name, info.size, became_active,
        )
        return {
            "version": info.to_dict(),
            "active_version_id": store.active_id,
            "activated": became_active or store.active_id == info.id,
        }

    @app.post("/api/versions/{version_id}/activate", tags=["versions"])
    async def activate_version(version_id: str, request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        try:
            info = store.set_active(version_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=f"版本 {version_id} 不存在") from exc
        log.info("换版：active -> %s（tftp_name=%s）", info.id, info.tftp_name)
        return {"active": info.to_dict()}

    @app.get("/api/active", tags=["versions"])
    async def get_active(request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        active = store.active_version
        return {"active": active.to_dict() if active else None}

    # ------------------------------------------------------------- log orders
    async def _parse_order_body(request: Request) -> dict[str, Any]:
        try:
            body = await request.json()
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=400, detail=f"请求体必须是 JSON 对象：{exc}") from exc
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="请求体必须是 JSON 对象")
        return body

    @app.post("/api/log-orders", tags=["log-orders"], status_code=201)
    async def create_log_order(request: Request) -> dict[str, Any]:
        """运维创建一笔诊断日志接收单。

        请求体：``{"max_bytes": 1048576, "note": "...", "order_id": "可选"}``
        - ``max_bytes`` 必填，1..LOG_MAX_LIMIT（默认天花板 1 MiB）；
        - 返回本单专用 TFTP 文件名 ``filename``，引导端用它发 octet WRQ。
        """
        log_store: LogOrderStore = request.app.state.log_store
        body = await _parse_order_body(request)

        raw_limit = body.get("max_bytes")
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int):
            raise HTTPException(
                status_code=400,
                detail="max_bytes 必填且必须是整数字节数（1..1048576，最多 1 MiB）",
            )
        note = body.get("note", "")
        if note is None:
            note = ""
        if not isinstance(note, str):
            raise HTTPException(status_code=400, detail="note 必须是字符串")
        order_id = body.get("order_id")
        if order_id is not None and not isinstance(order_id, str):
            raise HTTPException(status_code=400, detail="order_id 必须是字符串")

        try:
            order = log_store.create_order(
                max_bytes=raw_limit, note=note, order_id=order_id or None
            )
        except InvalidLogOrder as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except LogOrderConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        log.info(
            "创建日志接收单 %s：filename=%s max_bytes=%d note=%r",
            order.id, order.tftp_filename, order.max_bytes, order.note,
        )
        return {
            "order": order.to_dict(),
            "tftp": {
                "mode": "octet",
                "filename": order.tftp_filename,
                "host": settings.tftp_host if settings.tftp_host != "0.0.0.0" else "127.0.0.1",
                "port": settings.tftp_port,
            },
            "hint": (
                "在引导环境用 TFTP octet WRQ 向服务端上传该 filename；"
                "完成后 GET /api/log-orders/{id}/content 取回日志。"
            ),
        }

    @app.get("/api/log-orders", tags=["log-orders"])
    async def list_log_orders(request: Request) -> dict[str, Any]:
        log_store: LogOrderStore = request.app.state.log_store
        quota: StagingQuota = request.app.state.log_quota
        orders = log_store.list_orders()
        counts = {"pending": 0, "receiving": 0, "completed": 0, "failed": 0}
        for order in orders:
            counts[order.status] = counts.get(order.status, 0) + 1
        return {
            "counts": counts,
            "quota": quota.snapshot(),
            "orders": [order.to_dict() for order in orders],
        }

    @app.get("/api/log-quota", tags=["log-orders"])
    async def get_log_quota(request: Request) -> dict[str, Any]:
        quota: StagingQuota = request.app.state.log_quota
        return quota.snapshot()

    @app.get("/api/log-orders/{order_id}", tags=["log-orders"])
    async def get_log_order(order_id: str, request: Request) -> dict[str, Any]:
        log_store: LogOrderStore = request.app.state.log_store
        try:
            order = log_store.require(order_id)
        except LogOrderNotFound as exc:
            raise HTTPException(status_code=404, detail=f"日志接收单 {order_id} 不存在") from exc
        return {"order": order.to_dict()}

    @app.get("/api/log-orders/{order_id}/content", tags=["log-orders"])
    async def get_log_order_content(order_id: str, request: Request) -> FileResponse:
        """取回已完整落盘的日志（仅 completed 单可用；未完成/失败返回 409/404）。"""
        log_store: LogOrderStore = request.app.state.log_store
        try:
            order = log_store.require(order_id)
        except LogOrderNotFound as exc:
            raise HTTPException(status_code=404, detail=f"日志接收单 {order_id} 不存在") from exc
        if order.status != "completed" or not log_store.final_path(order).exists():
            raise HTTPException(
                status_code=409,
                detail=f"订单 {order_id} 尚未完成（status={order.status}），日志不可取回；"
                       "失败单可使用原 filename 重新 WRQ",
            )
        return FileResponse(
            str(log_store.final_path(order)),
            media_type="application/octet-stream",
            filename=f"{order.id}.log",
        )

    # ------------------------------------------------------------- transfers
    @app.get("/api/transfers", tags=["transfers"])
    async def list_transfers(
        request: Request, status: str | None = None
    ) -> dict[str, Any]:
        registry: TransferRegistry = request.app.state.registry
        if status is not None and status not in {"in_progress", "completed", "failed"}:
            raise HTTPException(
                status_code=400,
                detail="status 只能是 in_progress / completed / failed",
            )
        items = registry.snapshots(status=status)
        counts = {"in_progress": 0, "completed": 0, "failed": 0}
        for item in registry.snapshots():
            counts[item["status"]] = counts.get(item["status"], 0) + 1
        return {"counts": counts, "transfers": items}

    @app.get("/api/transfers/{transfer_id}", tags=["transfers"])
    async def get_transfer(transfer_id: str, request: Request) -> dict[str, Any]:
        registry: TransferRegistry = request.app.state.registry
        session = registry.get(transfer_id)
        if session is None:
            raise HTTPException(status_code=404, detail=f"传输记录 {transfer_id} 不存在")
        return session.snapshot()

    return app


# 供 `uvicorn app.main:app` 使用的默认应用（配置来自环境变量）。
app = create_app()
