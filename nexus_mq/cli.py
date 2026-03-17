import asyncio
import logging
import os
import signal
import sys
import uuid
from typing import Optional

import click

from nexus_mq.config import NexusConfig


def _setup_logging(level: str) -> None:
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stderr,
    )
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.error").setLevel(numeric_level)


class GracefulShutdown:
    def __init__(self) -> None:
        self._shutdown_event: asyncio.Event = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._logger = logging.getLogger("nexus_mq.shutdown")

    def register_task(self, task: asyncio.Task[None]) -> None:
        self._tasks.append(task)

    @property
    def should_stop(self) -> bool:
        return self._shutdown_event.is_set()

    def trigger(self) -> None:
        self._logger.info("Shutdown signal received")
        self._shutdown_event.set()

    async def wait(self) -> None:
        await self._shutdown_event.wait()

    async def cleanup(self) -> None:
        self._logger.info("Cancelling %d background tasks", len(self._tasks))
        for task in self._tasks:
            task.cancel()
        results = await asyncio.gather(*self._tasks, return_exceptions=True)
        for i, result in enumerate(results):
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                self._logger.error("Task %d raised during shutdown: %s", i, result)
        self._tasks.clear()


async def _run_broker_and_admin(config: NexusConfig) -> None:
    logger = logging.getLogger("nexus_mq.main")
    shutdown = GracefulShutdown()

    loop = asyncio.get_running_loop()

    if sys.platform != "win32":
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, shutdown.trigger)
    else:
        signal.signal(signal.SIGINT, lambda s, f: shutdown.trigger())
        signal.signal(signal.SIGTERM, lambda s, f: shutdown.trigger())

    broker = None
    try:
        from nexus_mq.broker import BrokerServer
        broker = BrokerServer(
            node_id=config.node_id,
            host=config.broker.host,
            port=config.broker.port,
        )
    except ImportError:
        logger.warning("BrokerServer not available, running admin API only")
    except Exception as exc:
        logger.warning("Failed to initialize BrokerServer: %s", exc)

    if broker is not None:
        start_fn = getattr(broker, "start", None)
        if start_fn is not None and callable(start_fn):
            try:
                result = start_fn()
                if asyncio.iscoroutine(result):
                    await result
                logger.info(
                    "Broker started on %s:%d (node_id=%s)",
                    config.broker.host, config.broker.port, config.node_id,
                )
            except Exception as exc:
                logger.error("Failed to start broker: %s", exc)
                broker = None

    from nexus_mq.admin.api import run_admin_server, create_app
    import uvicorn

    app = create_app(broker=broker)
    uvicorn_config = uvicorn.Config(
        app=app,
        host=config.broker.host,
        port=config.admin_port,
        log_level=config.log_level.lower(),
        access_log=True,
        loop="asyncio",
    )
    server = uvicorn.Server(uvicorn_config)

    logger.info("Admin API starting on %s:%d", config.broker.host, config.admin_port)

    admin_task = asyncio.create_task(server.serve())
    shutdown.register_task(admin_task)

    try:
        await shutdown.wait()
    except asyncio.CancelledError:
        pass

    logger.info("Initiating graceful shutdown")

    server.should_exit = True

    if broker is not None:
        stop_fn = getattr(broker, "stop", getattr(broker, "shutdown", None))
        if stop_fn is not None and callable(stop_fn):
            try:
                result = stop_fn()
                if asyncio.iscoroutine(result):
                    await result
                logger.info("Broker stopped")
            except Exception as exc:
                logger.error("Error stopping broker: %s", exc)

    await shutdown.cleanup()
    logger.info("Shutdown complete")


@click.group()
@click.version_option(version="1.0.0", prog_name="nexus-mq")
def main() -> None:
    pass


@main.command()
@click.option("--node-id", default=None, help="Unique node identifier")
@click.option("--host", default=None, help="Bind host address")
@click.option("--port", default=None, type=int, help="Broker port")
@click.option("--admin-port", default=None, type=int, help="Admin API port")
@click.option("--data-dir", default=None, help="Data directory path")
@click.option("--peers", default=None, help="Comma-separated peer addresses")
@click.option(
    "--log-level",
    default=None,
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], case_sensitive=False),
    help="Logging level",
)
def start(
    node_id: Optional[str],
    host: Optional[str],
    port: Optional[int],
    admin_port: Optional[int],
    data_dir: Optional[str],
    peers: Optional[str],
    log_level: Optional[str],
) -> None:
    config = NexusConfig.from_env()

    cli_args = {}
    if node_id is not None:
        cli_args["node_id"] = node_id
    if host is not None:
        cli_args["host"] = host
    if port is not None:
        cli_args["port"] = port
    if admin_port is not None:
        cli_args["admin_port"] = admin_port
    if data_dir is not None:
        cli_args["data_dir"] = data_dir
    if peers is not None:
        cli_args["peers"] = peers
    if log_level is not None:
        cli_args["log_level"] = log_level

    config.merge_cli(**cli_args)

    if not config.node_id:
        config.node_id = f"nexus-{uuid.uuid4().hex[:8]}"

    _setup_logging(config.log_level)
    logger = logging.getLogger("nexus_mq.cli")

    logger.info("NexusMQ starting with node_id=%s", config.node_id)
    logger.info("Broker: %s:%d", config.broker.host, config.broker.port)
    logger.info("Admin API: %s:%d", config.broker.host, config.admin_port)
    logger.info("Data dir: %s", config.storage.data_dir)
    if config.peers:
        logger.info("Peers: %s", ", ".join(config.peers))

    os.makedirs(config.storage.data_dir, exist_ok=True)

    try:
        asyncio.run(_run_broker_and_admin(config))
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as exc:
        logger.exception("Fatal error: %s", exc)
        sys.exit(1)


@main.command()
@click.option("--host", default="0.0.0.0", help="Bind host address")
@click.option("--admin-port", default=9700, type=int, help="Admin API port")
@click.option(
    "--log-level",
    default="INFO",
    type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], case_sensitive=False),
)
def admin_only(host: str, admin_port: int, log_level: str) -> None:
    _setup_logging(log_level)
    logger = logging.getLogger("nexus_mq.cli")
    logger.info("Starting Admin API only on %s:%d", host, admin_port)

    try:
        asyncio.run(
            _run_admin_only(host, admin_port)
        )
    except KeyboardInterrupt:
        logger.info("Interrupted by user")


async def _run_admin_only(host: str, port: int) -> None:
    import uvicorn
    from nexus_mq.admin.api import create_app

    app = create_app(broker=None)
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


@main.command()
def config_show() -> None:
    import json as json_mod
    cfg = NexusConfig.from_env()
    click.echo(json_mod.dumps(cfg.to_dict(), indent=2, default=str))


@main.command()
def version() -> None:
    from nexus_mq import __version__
    click.echo(f"nexus-mq {__version__}")


if __name__ == "__main__":
    main()
