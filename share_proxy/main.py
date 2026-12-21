"""Entry point: ``python -m share_proxy.main``."""

from __future__ import annotations

import asyncio
import logging
import signal
import ssl

from aiohttp import web

from .config import Config, ConfigError, load_config
from .mux import SniffProtocol
from .proxy import build_app

log = logging.getLogger("share_proxy")


def _build_ssl_context(cfg: Config) -> ssl.SSLContext | None:
    if not (cfg.tls_cert and cfg.tls_key):
        return None
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    try:
        ctx.load_cert_chain(cfg.tls_cert, cfg.tls_key)
    except (OSError, ssl.SSLError) as exc:
        raise SystemExit(f"TLS certificate error: {exc}") from exc
    return ctx


async def _serve_tls_mux(cfg: Config, ssl_context: ssl.SSLContext) -> None:
    """One listener: TLS ClientHello -> app, plain HTTP -> 301 https."""
    app = build_app(cfg)
    runner = web.AppRunner(app)
    await runner.setup()
    loop = asyncio.get_running_loop()
    listener = await loop.create_server(
        lambda: SniffProtocol(runner.server, ssl_context), # type: ignore
        cfg.proxy_host,
        cfg.proxy_port,
    )
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    log.info(
        "listening on https://%s:%s -> upstream %s, rclone remote %s (folder %s)",
        cfg.proxy_host,
        cfg.proxy_port,
        cfg.immich_upstream,
        cfg.rclone_remote,
        cfg.rclone_folder,
    )
    try:
        await stop.wait()
    finally:
        listener.close()
        await listener.wait_closed()
        await runner.cleanup()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        cfg = load_config()
    except ConfigError as exc:
        raise SystemExit(f"configuration error: {exc}") from exc

    ssl_context = _build_ssl_context(cfg)
    if ssl_context is not None:
        asyncio.run(_serve_tls_mux(cfg, ssl_context))
        return

    log.info(
        "listening on http://%s:%s -> upstream %s, rclone remote %s (folder %s)",
        cfg.proxy_host,
        cfg.proxy_port,
        cfg.immich_upstream,
        cfg.rclone_remote,
        cfg.rclone_folder,
    )
    web.run_app(build_app(cfg), host=cfg.proxy_host, port=cfg.proxy_port)


if __name__ == "__main__":
    main()
