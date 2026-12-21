"""Single-port HTTP/HTTPS multiplexer.

The proxy port serves TLS, but a plain-HTTP request to it must not just
die: the listener peeks at the first byte of every connection without
consuming it - ``0x16`` (a TLS ClientHello) hands the socket off to an
adopted TLS connection running the app, anything else is buffered until
the request headers are complete and answered with ``301`` to the same
path over ``https://``.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl
from typing import Any, Callable

log = logging.getLogger("share_proxy.mux")

TLS_HANDSHAKE_BYTE = 0x16
PEEK_INTERVAL_S = 0.05
PEEK_TIMEOUT_S = 10.0
MAX_HEADER_BYTES = 16384
HANDSHAKE_TIMEOUT_S = 15.0


def build_redirect_response(head: str, fallback_host: str) -> bytes:
    """``301`` sending the request to the same path over https.

    ``head`` is the raw header block (request line + headers). The
    ``Host`` header supplies the target host (it carries the port the
    client actually used); anything suspicious falls back to
    ``fallback_host`` (the local address of the connection).
    """
    lines = head.split("\r\n")
    parts = lines[0].split(" ") if lines else []
    path = parts[1] if len(parts) >= 2 and parts[1].startswith("/") else "/"
    host = fallback_host
    for line in lines[1:]:
        if line[:5].lower() == "host:":
            candidate = line[5:].strip()
            if candidate and not any(ch in candidate for ch in "/\\ \r\n"):
                host = candidate
            break
    location = f"https://{host}{path}"
    return (
        "HTTP/1.1 301 Moved Permanently\r\n"
        f"Location: {location}\r\n"
        "Content-Length: 0\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("latin-1")


class SniffProtocol(asyncio.Protocol):
    """Peek at the first byte: TLS -> adopt into the app, plain -> 301."""

    def __init__(
        self, app_factory: Callable[[], Any], ssl_context: ssl.SSLContext
    ) -> None:
        self._app_factory = app_factory
        self._ssl_context = ssl_context
        self._transport: asyncio.Transport | None = None
        # our own dup of the accepted fd (TransportSocket exposes no recv/dup)
        self._sock: socket.socket | None = None
        self._buf = b""
        self._state = "sniff"
        self._peek_attempts = 0

    def connection_made(self, transport: asyncio.Transport) -> None:
        self._transport = transport
        transport.pause_reading()
        info = transport.get_extra_info("socket")
        try:
            self._sock = info.dup()
        except OSError:
            transport.close()
            return
        self._peek()

    def data_received(self, data: bytes) -> None:
        # Only the plain branch reads; TLS sockets are handed off first.
        if self._state == "plain":
            self._buf += data
            self._maybe_redirect()

    def connection_lost(self, exc: Exception | None) -> None:
        if self._sock is not None:
            self._sock.close()
            self._sock = None
        self._transport = None

    def _peek(self) -> None:
        transport = self._transport
        sock = self._sock
        if (
            transport is None
            or sock is None
            or transport.is_closing()
            or self._state != "sniff"
        ):
            return
        try:
            data = sock.recv(32, socket.MSG_PEEK)
        except (BlockingIOError, InterruptedError):
            data = None
        except OSError:
            transport.close()
            return
        if data is None:
            self._peek_attempts += 1
            if self._peek_attempts * PEEK_INTERVAL_S >= PEEK_TIMEOUT_S:
                log.debug("sniff timeout; closing connection")
                transport.close()
            else:
                asyncio.get_running_loop().call_later(PEEK_INTERVAL_S, self._peek)
            return
        if not data:
            transport.close()
            return
        if data[0] == TLS_HANDSHAKE_BYTE:
            self._hand_to_tls()
        else:
            self._state = "plain"
            transport.resume_reading()
            self._maybe_redirect()

    def _hand_to_tls(self) -> None:
        transport = self._transport
        sock = self._sock
        assert transport is not None and sock is not None
        self._state = "tls"
        duplicate = sock
        self._sock = None  # ownership passes to the adopted connection
        # Close our transport (original fd): the duplicate keeps the TCP
        # connection alive with the unconsumed ClientHello still queued.
        transport.close()
        loop = asyncio.get_running_loop()

        async def adopt() -> None:
            try:
                await loop.connect_accepted_socket(
                    self._app_factory,
                    duplicate,
                    ssl=self._ssl_context,
                    ssl_handshake_timeout=HANDSHAKE_TIMEOUT_S,
                )
            except Exception as exc:
                duplicate.close()
                log.warning("TLS hand-off failed: %s", exc)

        loop.create_task(adopt())

    def _maybe_redirect(self) -> None:
        transport = self._transport
        if transport is None or self._state != "plain":
            return
        if b"\r\n\r\n" not in self._buf:
            if len(self._buf) > MAX_HEADER_BYTES:
                transport.close()
            return
        head, _rest, _keep = self._buf.partition(b"\r\n\r\n")
        fallback = "localhost"
        sock = transport.get_extra_info("socket")
        if sock is not None:
            try:
                ip, port = sock.getsockname()[:2]
                fallback = f"{ip}:{port}"
            except OSError:
                pass
        response = build_redirect_response(head.decode("latin-1"), fallback)
        self._state = "closed"
        transport.write(response)
        transport.close()
