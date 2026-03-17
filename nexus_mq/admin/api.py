import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Dict, Optional

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from nexus_mq.admin.routes import router as v1_router, set_broker_ref, get_broker, _safe_get
from nexus_mq.admin.schemas import ErrorResponse, MetricsSnapshot

logger = logging.getLogger("nexus_mq.admin")

_broker_instance: Any = None
_ready: bool = False
_start_time: float = 0.0


class MetricsWebSocketManager:
    def __init__(self) -> None:
        self._connections: list[WebSocket] = []
        self._task: Optional[asyncio.Task[None]] = None
        self._running: bool = False

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._connections.append(ws)

    def disconnect(self, ws: WebSocket) -> None:
        if ws in self._connections:
            self._connections.remove(ws)

    async def broadcast(self, data: Dict[str, Any]) -> None:
        payload = json.dumps(data, default=str)
        disconnected: list[WebSocket] = []
        for ws in self._connections:
            try:
                await ws.send_text(payload)
            except Exception:
                disconnected.append(ws)
        for ws in disconnected:
            self.disconnect(ws)

    async def _stream_loop(self, broker: Any, interval: float) -> None:
        while self._running:
            if not self._connections:
                await asyncio.sleep(interval)
                continue

            try:
                snapshot = _collect_metrics(broker)
                await self.broadcast(snapshot)
            except Exception:
                logger.exception("Error collecting metrics for WebSocket stream")

            await asyncio.sleep(interval)

    def start(self, broker: Any, interval: float = 5.0) -> None:
        self._running = True
        self._task = asyncio.create_task(self._stream_loop(broker, interval))

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

        for ws in list(self._connections):
            try:
                await ws.close()
            except Exception:
                pass
        self._connections.clear()


ws_manager = MetricsWebSocketManager()


def _collect_metrics(broker: Any) -> Dict[str, Any]:
    metrics_collector = _safe_get(broker, "metrics_collector", _safe_get(broker, "metrics"))
    node_id = _safe_get(broker, "node_id", "")
    uptime = time.monotonic() - _start_time

    data: Dict[str, Any] = {
        "timestamp": time.time(),
        "broker_id": str(node_id),
        "uptime_seconds": uptime,
    }

    if metrics_collector is not None:
        data["messages_in_total"] = _safe_get(metrics_collector, "messages_in_total", 0)
        data["messages_out_total"] = _safe_get(metrics_collector, "messages_out_total", 0)
        data["bytes_in_total"] = _safe_get(metrics_collector, "bytes_in_total", 0)
        data["bytes_out_total"] = _safe_get(metrics_collector, "bytes_out_total", 0)
        data["active_connections"] = _safe_get(metrics_collector, "active_connections", 0)
        data["messages_in_per_sec"] = _safe_get(metrics_collector, "messages_in_per_sec", 0.0)
        data["messages_out_per_sec"] = _safe_get(metrics_collector, "messages_out_per_sec", 0.0)
        data["bytes_in_per_sec"] = _safe_get(metrics_collector, "bytes_in_per_sec", 0.0)
        data["bytes_out_per_sec"] = _safe_get(metrics_collector, "bytes_out_per_sec", 0.0)

    topic_mgr = _safe_get(broker, "topic_manager")
    if topic_mgr is not None:
        topics_dict = _safe_get(topic_mgr, "topics", {})
        data["topic_count"] = len(topics_dict)

    controller = _safe_get(broker, "controller")
    if controller is not None:
        broker_registry = _safe_get(controller, "brokers", {})
        data["broker_count"] = len(broker_registry)

    return data


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    global _ready, _start_time
    _start_time = time.monotonic()
    logger.info("NexusMQ Admin API starting up")

    if _broker_instance is not None:
        set_broker_ref(_broker_instance)
        stream_interval = float(os.environ.get("NEXUS_METRICS_STREAM_INTERVAL", "5"))
        ws_manager.start(_broker_instance, interval=stream_interval)

    _ready = True
    logger.info("NexusMQ Admin API ready")
    yield
    logger.info("NexusMQ Admin API shutting down")
    _ready = False
    await ws_manager.stop()


def create_app(broker: Any = None) -> FastAPI:
    global _broker_instance
    _broker_instance = broker

    app = FastAPI(
        title="NexusMQ Admin API",
        version="1.0.0",
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=_get_cors_origins(),
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["X-Request-Id", "X-Total-Count"],
    )

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=ErrorResponse(
                error=exc.detail if isinstance(exc.detail, str) else str(exc.detail),
                status_code=exc.status_code,
            ).model_dump(mode="json"),
        )

    @app.exception_handler(ValueError)
    async def value_error_handler(request: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=ErrorResponse(
                error="Validation error",
                detail=str(exc),
                status_code=422,
            ).model_dump(mode="json"),
        )

    @app.exception_handler(Exception)
    async def generic_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled exception in admin API")
        return JSONResponse(
            status_code=500,
            content=ErrorResponse(
                error="Internal server error",
                detail=str(exc) if os.environ.get("NEXUS_DEBUG") else None,
                status_code=500,
            ).model_dump(mode="json"),
        )

    @app.middleware("http")
    async def request_id_middleware(request: Request, call_next: Any) -> Any:
        import uuid
        request_id = request.headers.get("X-Request-Id", str(uuid.uuid4()))
        response = await call_next(request)
        response.headers["X-Request-Id"] = request_id
        return response

    app.include_router(v1_router)

    @app.get("/health")
    async def health_check() -> Dict[str, Any]:
        return {
            "status": "up",
            "uptime_seconds": time.monotonic() - _start_time,
        }

    @app.get("/ready")
    async def readiness_check() -> JSONResponse:
        if not _ready:
            return JSONResponse(
                status_code=503,
                content={"status": "not_ready"},
            )

        broker = _broker_instance
        if broker is not None:
            broker_ready = _safe_get(broker, "is_ready", _safe_get(broker, "ready", True))
            if callable(broker_ready):
                broker_ready = broker_ready()
            if not broker_ready:
                return JSONResponse(
                    status_code=503,
                    content={"status": "broker_not_ready"},
                )

        return JSONResponse(
            status_code=200,
            content={"status": "ready"},
        )

    @app.websocket("/ws/metrics")
    async def websocket_metrics(websocket: WebSocket) -> None:
        await ws_manager.connect(websocket)
        try:
            while True:
                data = await websocket.receive_text()
                try:
                    msg = json.loads(data)
                except json.JSONDecodeError:
                    continue

                if msg.get("type") == "ping":
                    await websocket.send_text(json.dumps({"type": "pong"}))
                elif msg.get("type") == "subscribe":
                    await websocket.send_text(json.dumps({
                        "type": "subscribed",
                        "channel": msg.get("channel", "metrics"),
                    }))
        except WebSocketDisconnect:
            ws_manager.disconnect(websocket)
        except Exception:
            ws_manager.disconnect(websocket)

    static_dir = os.environ.get("NEXUS_STATIC_DIR")
    if static_dir and os.path.isdir(static_dir):
        app.mount("/static", StaticFiles(directory=static_dir), name="static")
        index_path = os.path.join(static_dir, "index.html")
        if os.path.isfile(index_path):
            from fastapi.responses import FileResponse

            @app.get("/")
            async def serve_index() -> FileResponse:
                return FileResponse(index_path)

    return app


def _get_cors_origins() -> list[str]:
    origins_env = os.environ.get("NEXUS_CORS_ORIGINS", "")
    if origins_env:
        return [o.strip() for o in origins_env.split(",") if o.strip()]
    return ["*"]


async def run_admin_server(
    broker: Any = None,
    host: str = "0.0.0.0",
    port: int = 9700,
) -> None:
    import uvicorn

    app = create_app(broker=broker)
    config = uvicorn.Config(
        app=app,
        host=host,
        port=port,
        log_level="info",
        access_log=True,
        loop="asyncio",
    )
    server = uvicorn.Server(config)
    await server.serve()
