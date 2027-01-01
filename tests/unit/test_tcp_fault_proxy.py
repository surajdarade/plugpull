from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from plugpull.harness.transport import TcpFaultProxy


class _StubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    committed: ClassVar[list[dict[str, object]]] = []
    response_status: ClassVar[int] = 200

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length))
        self.committed.append(payload)
        body = json.dumps({"status": "committed", "logical_id": payload["logical_id"]}).encode()
        self.send_response(self.response_status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return


@pytest.fixture
def upstream_server() -> tuple[ThreadingHTTPServer, threading.Thread, str]:
    _StubHandler.committed = []
    _StubHandler.response_status = 200
    server = ThreadingHTTPServer(("127.0.0.1", 0), _StubHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    try:
        yield server, thread, f"{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _post(
    url: str, *, logical_id: str, headers: dict[str, str] | None = None
) -> tuple[int, dict[str, object]]:
    body = json.dumps({"logical_id": logical_id}).encode()
    request = Request(
        f"{url}/refunds",
        data=body,
        headers={"Content-Type": "application/json", **(headers or {})},
        method="POST",
    )
    try:
        response = urlopen(request, timeout=3)
    except HTTPError as exc:
        response = exc
    with response:
        payload = json.loads(response.read())
        return int(response.status), payload


def test_proxy_resets_client_after_successful_upstream_commit(
    upstream_server: tuple[ThreadingHTTPServer, threading.Thread, str],
) -> None:
    _, _, address = upstream_server
    host, port_text = address.rsplit(":", 1)
    logical_id = "proxy-test:committed-then-reset"

    with TcpFaultProxy(upstream_host=host, upstream_port=int(port_text)) as proxy:
        with pytest.raises(OSError):
            _post(
                proxy.url,
                logical_id=logical_id,
                headers={"X-PP-Transport-Fault": "drop_response_after_commit"},
            )
        event = proxy.wait_for_drop(logical_id=logical_id, timeout=1)

    assert _StubHandler.committed == [{"logical_id": logical_id}]
    assert event.upstream_status == 200
    assert event.action == "tcp_rst_after_upstream_success"
    assert event.upstream_response_bytes > 0
    assert event.downstream_response_bytes == 0


def test_proxy_forwards_response_without_fault_header(
    upstream_server: tuple[ThreadingHTTPServer, threading.Thread, str],
) -> None:
    _, _, address = upstream_server
    host, port_text = address.rsplit(":", 1)
    logical_id = "proxy-test:normal-forward"

    with TcpFaultProxy(upstream_host=host, upstream_port=int(port_text)) as proxy:
        status, payload = _post(proxy.url, logical_id=logical_id)
        assert proxy.events == ()

    assert status == 200
    assert payload["logical_id"] == logical_id
    assert _StubHandler.committed == [{"logical_id": logical_id}]


def test_proxy_does_not_reset_non_successful_upstream_response(
    upstream_server: tuple[ThreadingHTTPServer, threading.Thread, str],
) -> None:
    _, _, address = upstream_server
    host, port_text = address.rsplit(":", 1)
    _StubHandler.response_status = 503

    with TcpFaultProxy(upstream_host=host, upstream_port=int(port_text)) as proxy:
        status, payload = _post(
            proxy.url,
            logical_id="proxy-test:upstream-503",
            headers={"X-PP-Transport-Fault": "drop_response_after_commit"},
        )
        assert proxy.events == ()

    assert status == 503
    assert payload["status"] == "committed"
