"""Small controllable TCP fault proxy for PostgreSQL integration experiments."""

from __future__ import annotations

import contextlib
import math
import select
import socket
import struct
import threading
import time
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class _ConnectionPair:
    client: socket.socket
    upstream: socket.socket


class PostgresTcpFaultProxy:
    """Forward PostgreSQL TCP traffic while allowing deterministic connection faults.

    The proxy is intentionally protocol-agnostic. It does not terminate TLS or
    interpret PostgreSQL messages; it forwards byte streams and can reject new
    connections, reset active TCP streams, or add per-chunk latency.
    """

    def __init__(
        self,
        upstream_host: str,
        upstream_port: int,
        *,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        connect_timeout_seconds: float = 3.0,
        select_interval_seconds: float = 0.1,
    ) -> None:
        if not upstream_host.strip():
            raise ValueError("upstream_host must be non-empty")
        if not 1 <= upstream_port <= 65535:
            raise ValueError("upstream_port must be between 1 and 65535")
        if not 0 <= listen_port <= 65535:
            raise ValueError("listen_port must be between 0 and 65535")
        if (
            not math.isfinite(connect_timeout_seconds)
            or not math.isfinite(select_interval_seconds)
            or connect_timeout_seconds <= 0
            or select_interval_seconds <= 0
        ):
            raise ValueError("proxy timeouts must be finite and positive")

        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.listen_host = listen_host
        self.listen_port = listen_port
        self.connect_timeout_seconds = connect_timeout_seconds
        self.select_interval_seconds = select_interval_seconds

        self._listener: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._closed = threading.Event()
        self._lock = threading.RLock()
        self._connections: dict[int, _ConnectionPair] = {}
        self._next_connection_id = 1
        self._blocked = False
        self._latency_seconds = 0.0
        self._accepted_connections = 0
        self._blocked_connections = 0
        self._upstream_failures = 0
        self._reset_connections = 0
        self._bytes_client_to_server = 0
        self._bytes_server_to_client = 0
        self._relay_threads: set[threading.Thread] = set()

    @property
    def address(self) -> tuple[str, int]:
        if self._listener is None:
            raise RuntimeError("proxy has not been started")
        address = self._listener.getsockname()
        return str(address[0]), int(address[1])

    @property
    def active_connections(self) -> int:
        with self._lock:
            return len(self._connections)

    def start(self) -> PostgresTcpFaultProxy:
        if self._listener is not None:
            raise RuntimeError("proxy has already been started")
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.listen_host, self.listen_port))
        listener.listen(128)
        listener.settimeout(self.select_interval_seconds)
        self._listener = listener
        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name="plugpull-postgres-fault-proxy",
            daemon=True,
        )
        self._accept_thread.start()
        return self

    def block_new_connections(self) -> None:
        """Reject subsequently accepted client sockets with a TCP reset."""

        with self._lock:
            self._blocked = True

    def allow_new_connections(self) -> None:
        """Allow new connections to reach PostgreSQL again."""

        with self._lock:
            self._blocked = False

    def set_latency_ms(self, latency_ms: float) -> None:
        if latency_ms < 0 or latency_ms > 1_000:
            raise ValueError("latency_ms must be between 0 and 1000")
        with self._lock:
            self._latency_seconds = latency_ms / 1_000.0

    def reset_active_connections(self) -> int:
        """Abort every currently proxied TCP connection using an RST close."""

        with self._lock:
            pairs = list(self._connections.values())
            self._reset_connections += len(pairs)
        for pair in pairs:
            self._abort_socket(pair.client)
            self._abort_socket(pair.upstream)
        return len(pairs)

    def snapshot(self) -> dict[str, int | bool | float]:
        with self._lock:
            return {
                "active_connections": len(self._connections),
                "accepted_connections": self._accepted_connections,
                "blocked_connections": self._blocked_connections,
                "upstream_failures": self._upstream_failures,
                "reset_connections": self._reset_connections,
                "bytes_client_to_server": self._bytes_client_to_server,
                "bytes_server_to_client": self._bytes_server_to_client,
                "new_connections_blocked": self._blocked,
                "latency_ms_per_forwarded_chunk": self._latency_seconds * 1_000.0,
            }

    @staticmethod
    def _abort_socket(sock: socket.socket) -> None:
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("hh", 1, 0))
        with contextlib.suppress(OSError):
            sock.close()

    def _accept_loop(self) -> None:
        listener = self._listener
        if listener is None:
            return
        while not self._closed.is_set():
            try:
                client, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                if self._closed.is_set():
                    return
                continue

            with self._lock:
                blocked = self._blocked
            if blocked:
                with self._lock:
                    self._blocked_connections += 1
                self._abort_socket(client)
                continue

            try:
                upstream = socket.create_connection(
                    (self.upstream_host, self.upstream_port),
                    timeout=self.connect_timeout_seconds,
                )
                client.setblocking(True)
                upstream.setblocking(True)
            except OSError:
                with self._lock:
                    self._upstream_failures += 1
                self._abort_socket(client)
                continue

            with self._lock:
                connection_id = self._next_connection_id
                self._next_connection_id += 1
                self._accepted_connections += 1
                self._connections[connection_id] = _ConnectionPair(client, upstream)
                thread = threading.Thread(
                    target=self._relay,
                    args=(connection_id, client, upstream),
                    name=f"plugpull-postgres-proxy-{connection_id}",
                    daemon=True,
                )
                self._relay_threads.add(thread)
            thread.start()

    def _relay(
        self,
        connection_id: int,
        client: socket.socket,
        upstream: socket.socket,
    ) -> None:
        try:
            while not self._closed.is_set():
                try:
                    readable, _, _ = select.select(
                        [client, upstream], [], [], self.select_interval_seconds
                    )
                except (OSError, ValueError):
                    return
                for source in readable:
                    try:
                        payload = source.recv(65_536)
                    except OSError:
                        return
                    if not payload:
                        return
                    target = upstream if source is client else client
                    try:
                        target.sendall(payload)
                    except OSError:
                        return
                    with self._lock:
                        if source is client:
                            self._bytes_client_to_server += len(payload)
                        else:
                            self._bytes_server_to_client += len(payload)
                        latency = self._latency_seconds
                    if latency:
                        time.sleep(latency)
        finally:
            with self._lock:
                self._connections.pop(connection_id, None)
                self._relay_threads.discard(threading.current_thread())
            for sock in (client, upstream):
                with contextlib.suppress(OSError):
                    sock.shutdown(socket.SHUT_RDWR)

                with contextlib.suppress(OSError):
                    sock.close()

    def close(self) -> None:
        if self._closed.is_set():
            return
        self._closed.set()
        listener = self._listener
        if listener is not None:
            with contextlib.suppress(OSError):
                listener.close()
        self.reset_active_connections()
        accept_thread = self._accept_thread
        if accept_thread is not None:
            accept_thread.join(timeout=2.0)
        with self._lock:
            threads = list(self._relay_threads)
        for thread in threads:
            thread.join(timeout=1.0)

    def __enter__(self) -> PostgresTcpFaultProxy:
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.close()
