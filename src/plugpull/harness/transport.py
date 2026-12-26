"""TCP fault proxy used to inject a real post-commit response reset.

The proxy sits between a SUT worker and the Effect Oracle. For a marked
``POST /refunds`` request it forwards the complete HTTP request, reads the
Oracle's complete response, and only then resets the downstream TCP connection
without forwarding any response bytes. The Oracle therefore commits normally;
the worker observes a transport failure rather than an application-level
simulation marker.

This is a local test harness primitive, not a general-purpose HTTP proxy. It
supports one HTTP/1.1 request per connection with Content-Length framing, which
matches the urllib client used by the current harness.
"""

from __future__ import annotations

import json
import socket
import socketserver
import struct
import sys
import threading
import time
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, cast


@dataclass(frozen=True, slots=True)
class TcpFaultEvent:
    """Evidence that an upstream response was suppressed with a TCP reset."""

    sequence: int
    method: str
    path: str
    logical_id: str | None
    upstream_status: int
    action: str
    upstream_response_bytes: int
    downstream_response_bytes: int
    occurred_at_unix: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "sequence": self.sequence,
            "method": self.method,
            "path": self.path,
            "logical_id": self.logical_id,
            "upstream_status": self.upstream_status,
            "action": self.action,
            "upstream_response_bytes": self.upstream_response_bytes,
            "downstream_response_bytes": self.downstream_response_bytes,
            "occurred_at_unix": self.occurred_at_unix,
        }


class TcpFaultProxyError(RuntimeError):
    """Raised when the proxy cannot safely establish the requested fault."""


class _ProxyServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False

    def __init__(self, address: tuple[str, int], owner: TcpFaultProxy) -> None:
        self.owner = owner
        super().__init__(address, _ProxyHandler)


class _ProxyHandler(socketserver.BaseRequestHandler):
    server: _ProxyServer

    def handle(self) -> None:
        client = cast(socket.socket, self.request)
        owner = self.server.owner
        client.settimeout(owner.io_timeout_seconds)
        try:
            request_head, request_body = _read_request(client)
            request_line, headers = _parse_headers(request_head)
            method, path, version = _parse_request_line(request_line)
            requested_fault = headers.get("x-pp-transport-fault")
            targeted_post = method.upper() == "POST" and path.split("?", 1)[0] == owner.target_path
            should_drop = requested_fault == "drop_response_after_commit" and targeted_post
            should_record_forward = (
                requested_fault
                in {
                    "forward_response",
                    "forward_response_then_pause",
                }
                and targeted_post
            )

            upstream_request = _build_upstream_request(
                request_line=(method, path, version),
                headers=headers,
                body=request_body,
                upstream_host=owner.upstream_host,
                upstream_port=owner.upstream_port,
            )
            with socket.create_connection(
                (owner.upstream_host, owner.upstream_port),
                timeout=owner.io_timeout_seconds,
            ) as upstream:
                upstream.settimeout(owner.io_timeout_seconds)
                upstream.sendall(upstream_request)
                upstream_response = _read_until_eof(upstream)

            upstream_status = _response_status(upstream_response)
            if should_drop and 200 <= upstream_status < 300:
                logical_id = _logical_id(request_body)
                owner._record_drop(
                    method=method,
                    path=path,
                    logical_id=logical_id,
                    upstream_status=upstream_status,
                    upstream_response_bytes=len(upstream_response),
                )
                _reset_tcp_connection(client)
                return

            client.sendall(upstream_response)
            if should_record_forward and 200 <= upstream_status < 300:
                owner._record_forward(
                    method=method,
                    path=path,
                    logical_id=_logical_id(request_body),
                    upstream_status=upstream_status,
                    upstream_response_bytes=len(upstream_response),
                    downstream_response_bytes=len(upstream_response),
                )
        except (OSError, ValueError, TcpFaultProxyError) as exc:
            _send_bad_gateway(client, str(exc))


def _read_request(client: socket.socket) -> tuple[bytes, bytes]:
    buffer = bytearray()
    delimiter = b"\r\n\r\n"
    while delimiter not in buffer:
        chunk = client.recv(16_384)
        if not chunk:
            raise TcpFaultProxyError("client closed before sending complete HTTP headers")
        buffer.extend(chunk)
        if len(buffer) > 65_536:
            raise TcpFaultProxyError("HTTP request headers exceed 64 KiB")

    head, trailing = bytes(buffer).split(delimiter, 1)
    _, headers = _parse_headers(head)
    if headers.get("transfer-encoding", "").lower() == "chunked":
        raise TcpFaultProxyError("chunked request bodies are not supported by this test proxy")
    raw_length = headers.get("content-length", "0")
    try:
        content_length = int(raw_length)
    except ValueError as exc:
        raise TcpFaultProxyError("invalid Content-Length header") from exc
    if content_length < 0 or content_length > 2_097_152:
        raise TcpFaultProxyError("request body length is outside the 0..2 MiB proxy limit")

    body = bytearray(trailing[:content_length])
    while len(body) < content_length:
        chunk = client.recv(min(65_536, content_length - len(body)))
        if not chunk:
            raise TcpFaultProxyError("client closed before sending complete HTTP body")
        body.extend(chunk)
    return head, bytes(body)


def _parse_headers(head: bytes) -> tuple[str, dict[str, str]]:
    try:
        lines = head.decode("iso-8859-1").split("\r\n")
    except UnicodeDecodeError as exc:  # pragma: no cover - iso-8859-1 decodes every byte
        raise TcpFaultProxyError("invalid HTTP header encoding") from exc
    if not lines or not lines[0]:
        raise TcpFaultProxyError("missing HTTP request/status line")
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if not line:
            continue
        if ":" not in line:
            raise TcpFaultProxyError(f"malformed HTTP header line: {line!r}")
        name, value = line.split(":", 1)
        headers[name.strip().lower()] = value.strip()
    return lines[0], headers


def _parse_request_line(line: str) -> tuple[str, str, str]:
    parts = line.split()
    if len(parts) != 3 or not parts[2].startswith("HTTP/"):
        raise TcpFaultProxyError(f"malformed HTTP request line: {line!r}")
    return parts[0], parts[1], parts[2]


def _build_upstream_request(
    *,
    request_line: tuple[str, str, str],
    headers: dict[str, str],
    body: bytes,
    upstream_host: str,
    upstream_port: int,
) -> bytes:
    method, path, version = request_line
    lines = [f"{method} {path} {version}"]
    for name, value in headers.items():
        if name in {"x-pp-transport-fault", "connection", "proxy-connection", "host"}:
            continue
        lines.append(f"{name}: {value}")
    host = upstream_host if upstream_port == 80 else f"{upstream_host}:{upstream_port}"
    lines.extend((f"Host: {host}", "Connection: close", "", ""))
    return "\r\n".join(lines).encode("iso-8859-1") + body


def _read_until_eof(connection: socket.socket) -> bytes:
    response = bytearray()
    while True:
        chunk = connection.recv(65_536)
        if not chunk:
            return bytes(response)
        response.extend(chunk)
        if len(response) > 8_388_608:
            raise TcpFaultProxyError("upstream response exceeds the 8 MiB proxy limit")


def _response_status(response: bytes) -> int:
    first_line = response.split(b"\r\n", 1)[0]
    try:
        parts = first_line.decode("iso-8859-1").split()
        if len(parts) < 2 or not parts[0].startswith("HTTP/"):
            raise ValueError
        return int(parts[1])
    except ValueError as exc:
        raise TcpFaultProxyError("upstream returned a malformed HTTP response") from exc


def _logical_id(body: bytes) -> str | None:
    try:
        payload = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if isinstance(payload, dict):
        logical_id = payload.get("logical_id")
        if isinstance(logical_id, str):
            return logical_id
    return None


def _reset_tcp_connection(client: socket.socket) -> None:
    # SO_LINGER with a zero timeout requests an abortive close (TCP RST).
    # Windows uses two unsigned shorts; POSIX uses two native ints.
    linger = struct.pack("HH", 1, 0) if sys.platform == "win32" else struct.pack("ii", 1, 0)
    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
    client.close()


def _send_bad_gateway(client: socket.socket, detail: str) -> None:
    body = json.dumps({"error": "proxy_upstream_failure", "detail": detail}).encode("utf-8")
    response = (
        b"HTTP/1.1 502 Bad Gateway\r\n"
        b"Content-Type: application/json\r\n"
        + f"Content-Length: {len(body)}\r\n".encode("ascii")
        + b"Connection: close\r\n\r\n"
        + body
    )
    with suppress(OSError):
        client.sendall(response)


class TcpFaultProxy:
    """Local reverse proxy that can RST a response after upstream success."""

    def __init__(
        self,
        *,
        upstream_host: str,
        upstream_port: int,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        target_path: str = "/refunds",
        io_timeout_seconds: float = 10.0,
    ) -> None:
        if not upstream_host or not (1 <= upstream_port <= 65_535):
            raise ValueError("a valid upstream host and port are required")
        if not (0 <= listen_port <= 65_535):
            raise ValueError("listen_port must be between 0 and 65535")
        if not target_path.startswith("/"):
            raise ValueError("target_path must start with '/'")
        if io_timeout_seconds <= 0:
            raise ValueError("io_timeout_seconds must be positive")
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.target_path = target_path
        self.io_timeout_seconds = io_timeout_seconds
        self._server: _ProxyServer | None = None
        self._thread: threading.Thread | None = None
        self._condition = threading.Condition()
        self._events: list[TcpFaultEvent] = []

    @property
    def url(self) -> str:
        if self._server is None:
            raise RuntimeError("TCP fault proxy has not been started")
        address = self._server.server_address
        host = cast(str, address[0])
        port = address[1]
        return f"http://{host}:{port}"

    @property
    def events(self) -> tuple[TcpFaultEvent, ...]:
        with self._condition:
            return tuple(self._events)

    def start(self) -> TcpFaultProxy:
        if self._server is not None:
            raise RuntimeError("TCP fault proxy is already running")
        self._server = _ProxyServer((self.listen_host, self.listen_port), self)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="plugpull-tcp-fault-proxy",
            daemon=True,
        )
        self._thread.start()
        return self

    def close(self) -> None:
        server = self._server
        if server is None:
            return
        server.shutdown()
        server.server_close()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=5)
        self._server = None
        self._thread = None

    def wait_for_event(
        self, *, logical_id: str, timeout: float, action: str | None = None
    ) -> TcpFaultEvent:
        """Wait for a matching downstream transport action."""

        deadline = time.monotonic() + timeout
        with self._condition:
            while True:
                for event in self._events:
                    if event.logical_id == logical_id and (
                        action is None or event.action == action
                    ):
                        return event
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"No transport event for logical_id={logical_id!r}, action={action!r}"
                    )
                self._condition.wait(remaining)

    def wait_for_drop(self, *, logical_id: str, timeout: float) -> TcpFaultEvent:
        """Backward-compatible wait for the v2 TCP reset event."""

        return self.wait_for_event(
            logical_id=logical_id,
            timeout=timeout,
            action="tcp_rst_after_upstream_success",
        )

    def _record_drop(
        self,
        *,
        method: str,
        path: str,
        logical_id: str | None,
        upstream_status: int,
        upstream_response_bytes: int,
    ) -> None:
        with self._condition:
            event = TcpFaultEvent(
                sequence=len(self._events) + 1,
                method=method,
                path=path,
                logical_id=logical_id,
                upstream_status=upstream_status,
                action="tcp_rst_after_upstream_success",
                upstream_response_bytes=upstream_response_bytes,
                downstream_response_bytes=0,
                occurred_at_unix=time.time(),
            )
            self._events.append(event)
            self._condition.notify_all()

    def _record_forward(
        self,
        *,
        method: str,
        path: str,
        logical_id: str | None,
        upstream_status: int,
        upstream_response_bytes: int,
        downstream_response_bytes: int,
    ) -> None:
        with self._condition:
            event = TcpFaultEvent(
                sequence=len(self._events) + 1,
                method=method,
                path=path,
                logical_id=logical_id,
                upstream_status=upstream_status,
                action="upstream_response_forwarded",
                upstream_response_bytes=upstream_response_bytes,
                downstream_response_bytes=downstream_response_bytes,
                occurred_at_unix=time.time(),
            )
            self._events.append(event)
            self._condition.notify_all()

    def __enter__(self) -> TcpFaultProxy:
        return self.start()

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()
