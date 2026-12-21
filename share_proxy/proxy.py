"""aiohttp application: intercept share creation, proxy everything else."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import aiohttp
from aiohttp import web
from multidict import CIMultiDict

from .config import Config
from .share import (
    ShareError,
    ValidationError,
    auth_headers,
    delete_share,
    derive_share_key,
    merge_description,
    patch_share_description,
    push_share_assets,
    resolve_asset_ids,
)

log = logging.getLogger("share_proxy.proxy")

SHARE_PATH = "/api/shared-links"

# Hop-by-hop headers (RFC 7230) - never forwarded in either direction.
# Content-Length and Host are recomputed by the aiohttp client.
HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "host",
}

CFG_KEY = web.AppKey("cfg", Config)
SESSION_KEY = web.AppKey("session", aiohttp.ClientSession)

# Extra headers owned by the WebSocket handshake itself (aiohttp manages
# them when we dial the upstream socket).
WS_HANDSHAKE_HEADERS = HOP_BY_HOP | {
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-extensions",
    "sec-websocket-protocol",
}


def _request_headers(headers: Any) -> dict[str, str]:
    """Headers for the upstream request (hop-by-hop + length/host stripped)."""
    return {
        name: value
        for name, value in headers.items()
        if name.lower() not in HOP_BY_HOP
    }


def _response_headers(headers: Any) -> CIMultiDict[str, str]:#type: ignore line 75
    """Headers for the client response (hop-by-hop stripped, length kept).

    A ``CIMultiDict``, not a ``dict``: responses like Immich's login carry
    several ``Set-Cookie`` headers and a plain dict would keep only the
    last one, dropping the auth token cookie.
    """
    out: CIMultiDict[str, str] = CIMultiDict()#type: ignore multidict can have multiple values via kwargs
    for name, value in headers.items():
        if name.lower() not in HOP_BY_HOP | {"content-length"}:
            out.add(name, value)
    return out


async def _forward_stream(
    request: web.Request, target_url: str, *, body: bytes | None = None
) -> web.StreamResponse:
    """Proxy to ``target_url``, streaming the response body to the client."""
    session: aiohttp.ClientSession = request.app[SESSION_KEY]
    headers = _request_headers(request.headers)

    if body is not None:
        data: Any = body
    elif request.content_length:
        headers["Content-Length"] = str(request.content_length)
        data = request.content
    else:
        data = None

    try:
        async with session.request(
            request.method, target_url, headers=headers, data=data
        ) as upstream:
            out_headers = _response_headers(upstream.headers)
            response = web.StreamResponse(status=upstream.status, headers=out_headers)
            if "Content-Length" not in response.headers:
                response.enable_chunked_encoding()
            await response.prepare(request)
            async for chunk in upstream.content.iter_chunked(64 * 1024):
                await response.write(chunk)
            await response.write_eof()
            return response
    except aiohttp.ClientError as exc:
        log.error("upstream %s failed: %s", target_url, exc)
        return web.json_response(
            {"error": f"immich upstream unreachable: {exc}"}, status=502
        )


async def _forward_buffered(
    request: web.Request, target_url: str, *, body: bytes | None = None
) -> tuple[web.Response, bytes]:
    """Proxy to ``target_url`` and buffer the (small) response body."""
    session: aiohttp.ClientSession = request.app[SESSION_KEY]
    headers = _request_headers(request.headers)
    # We must parse the body as JSON - ask for an uncompressed response.
    headers["Accept-Encoding"] = "identity"

    if body is not None:
        data: Any = body
    elif request.content_length:
        headers["Content-Length"] = str(request.content_length)
        data = request.content
    else:
        data = None

    try:
        async with session.request(
            request.method, target_url, headers=headers, data=data
        ) as upstream:
            payload = await upstream.read()
            out_headers = _response_headers(upstream.headers)
            out_headers["Content-Length"] = str(len(payload))
            response = web.Response(
                status=upstream.status, headers=out_headers, body=payload
            )
            return response, payload
    except aiohttp.ClientError as exc:
        log.error("upstream %s failed: %s", target_url, exc)
        response = web.json_response(
            {"error": f"immich upstream unreachable: {exc}"}, status=502
        )
        return response, b"{}"


async def _forward_websocket(
    request: web.Request, target_url: str
) -> web.StreamResponse:
    """Proxy a WebSocket upgrade end-to-end (Immich's socket.io realtime)."""
    session: aiohttp.ClientSession = request.app[SESSION_KEY]
    headers = {
        name: value
        for name, value in request.headers.items()
        if name.lower() not in WS_HANDSHAKE_HEADERS
    }
    protocols: list[str] = []
    for raw in request.headers.getall("Sec-WebSocket-Protocol", []):
        protocols.extend(p.strip() for p in raw.split(",") if p.strip())

    try:
        kwargs: dict[str, Any] = {}
        if protocols:
            kwargs["protocols"] = protocols
        upstream = await session.ws_connect(target_url, headers=headers, **kwargs)
    except (aiohttp.ClientError, OSError) as exc:
        log.error("upstream ws %s failed: %s", target_url, exc)
        return web.json_response(
            {"error": f"immich upstream ws unreachable: {exc}"}, status=502
        )

    ws = web.WebSocketResponse()
    await ws.prepare(request)

    async def pump(
        src: aiohttp.ClientWebSocketResponse | web.WebSocketResponse,
        dst: aiohttp.ClientWebSocketResponse | web.WebSocketResponse,
    ) -> None:
        async for msg in src:
            if msg.type == aiohttp.WSMsgType.TEXT:
                await dst.send_str(msg.data)
            elif msg.type == aiohttp.WSMsgType.BINARY:
                await dst.send_bytes(msg.data)
            elif msg.type == aiohttp.WSMsgType.PING:
                await dst.ping(msg.data)
            elif msg.type == aiohttp.WSMsgType.PONG:
                await dst.pong(msg.data)
            else:
                break

    try:
        await asyncio.gather(
            pump(ws, upstream), pump(upstream, ws), return_exceptions=True
        )
    finally:
        await upstream.close()
        await ws.close()
    return ws


async def _notify_webhook(
    session: aiohttp.ClientSession, cfg: Config, payload: dict[str, Any]
) -> None:
    if not cfg.share_webhook_url:
        return
    try:
        async with session.post(
            cfg.share_webhook_url,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=15),
        ) as resp:
            if resp.status >= 400:
                log.warning(
                    "share webhook %s -> HTTP %s", cfg.share_webhook_url, resp.status
                )
    except (aiohttp.ClientError, TimeoutError) as exc:
        log.warning("share webhook failed: %s", exc)


async def handle_shared_link_create(request: web.Request) -> web.StreamResponse:
    """Intercept POST /api/shared-links: push assets, inject the share URL.

    Two-phase: the share is created in Immich first (so its ``key`` is
    known), assets are uploaded to ``share/<key>/<file>`` (original file
    names kept), then with ``S3_PUBLIC_BASE`` the response key is
    rewritten to ``<key>/<file>`` and the description URL is PATCHed back
    in. On push failure the share is rolled back.
    """
    cfg: Config = request.app[CFG_KEY]
    session: aiohttp.ClientSession = request.app[SESSION_KEY]
    target = f"{cfg.immich_upstream}{request.rel_url.path_qs}"

    raw = await request.read()
    try:
        body = json.loads(raw) if raw else None
    except ValueError:
        body = None
    if not isinstance(body, dict):
        # Not JSON we understand - let Immich handle it unchanged.
        return await _forward_stream(request, target, body=raw)

    headers = auth_headers(request.headers)
    try:
        asset_ids = await resolve_asset_ids(session, cfg, headers, body)
    except ValidationError as exc:
        return web.json_response({"error": str(exc)}, status=400)
    except ShareError as exc:
        return web.json_response({"error": str(exc)}, status=502)

    if not asset_ids:
        # Nothing to push (e.g. unknown payload shape) - plain pass-through.
        return await _forward_stream(request, target, body=raw)

    # Phase 1: create the share in Immich (payload forwarded unchanged).
    response, payload = await _forward_buffered(request, target, body=raw)
    if not 200 <= response.status < 300:
        return response

    try:
        parsed: Any = json.loads(payload)
    except ValueError:
        parsed = None
    if not isinstance(parsed, dict) or not parsed.get("key"):
        log.warning("share create response has no key; push skipped")
        return response
    share_key = str(parsed["key"])
    share_id = parsed.get("id")

    # Phase 2: upload the assets under share/<key>.
    try:
        results = await push_share_assets(
            session, cfg, headers, asset_ids, share_key
        )
    except ShareError as exc:
        message = str(exc)
        log.error("share push failed: %s", message)
        if share_id:
            await delete_share(session, cfg, headers, str(share_id))
        return web.json_response(
            {"error": f"rclone push failed: {message}"},
            status=502,
            headers={"X-Rclone-Share-Error": message[:500]},
        )

    urls = [result.url for result in results]

    # Phase 3: native key rewrite (S3 mode) + description PATCH.
    mutated = False
    if cfg.s3_public_base:
        # {external}/share/{key} must resolve to the uploaded object
        # share/<key>/<file>: rewrite the response key to <key>/<file>
        # (the key stored in Immich stays the original).
        parsed["key"] = derive_share_key(share_key, results[0].object_key)
        mutated = True

    if cfg.inject_description and share_id:
        original_description = parsed.get("description")
        merged = merge_description(original_description, urls)
        if merged != original_description:
            try:
                await patch_share_description(
                    session,
                    cfg,
                    headers,
                    str(share_id),
                    merged,
                    parsed.get("slug"),
                )
            except ShareError as exc:
                # The files are up: the native link still works, only the
                # description text is missing.
                log.warning(
                    "description PATCH failed (native link unaffected): %s",
                    exc,
                )
            else:
                parsed["description"] = merged
                mutated = True

    if mutated:
        body_bytes = json.dumps(parsed).encode("utf-8")
        response.body = body_bytes
        response.headers["Content-Length"] = str(len(body_bytes))

    response.headers["X-Rclone-Share-Url"] = ", ".join(urls)
    await _notify_webhook(
        session,
        cfg,
        {
            "source": "immich-share-proxy",
            "shareId": share_id,
            "assetIds": [result.asset_id for result in results],
            "urls": urls,
            "remotePaths": [result.remote_path for result in results],
        },
    )
    return response


async def handle_passthrough(request: web.Request) -> web.StreamResponse:
    cfg: Config = request.app[CFG_KEY]
    target = f"{cfg.immich_upstream}{request.rel_url.path_qs}"
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return await _forward_websocket(request, target)
    return await _forward_stream(request, target)


async def _on_startup(app: web.Application) -> None:
    # auto_decompress=False: the proxy must forward response bodies verbatim
    # (gzip/br/zstd) together with their Content-Encoding header.
    app[SESSION_KEY] = aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=None), auto_decompress=False
    )


async def _on_cleanup(app: web.Application) -> None:
    session: aiohttp.ClientSession | None = app.get(SESSION_KEY)
    if session is not None:
        await session.close()


def build_app(cfg: Config) -> web.Application:
    app = web.Application()
    app[CFG_KEY] = cfg
    app.on_startup.append(_on_startup)
    app.on_cleanup.append(_on_cleanup)
    app.router.add_post(SHARE_PATH, handle_shared_link_create)
    app.router.add_route("*", "/{path:.*}", handle_passthrough)
    return app
