from __future__ import annotations

import socket
import threading
import time
from collections.abc import Iterator
from contextlib import closing, suppress

import pytest

from plugpull.harness.postgres_network_faults_v10 import (
    MultiInstanceV9Error,
    PostgresNetworkFaultsV10Config,
    _claim_outage_ledger_differences,
    _dsn_through_proxy,
    _outage_wave_valid,
    _postgres_endpoint,
    _probe_backend_pid,
    _schema_name,
)
from plugpull.harness.postgres_tcp_fault_proxy import PostgresTcpFaultProxy


class _EchoServer:
    def __init__(self) -> None:
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(16)
        self.listener.settimeout(0.1)
        self.port = int(self.listener.getsockname()[1])
        self.closed = threading.Event()
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self) -> None:
        while not self.closed.is_set():
            try:
                client, _ = self.listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            threading.Thread(target=self._echo, args=(client,), daemon=True).start()

    @staticmethod
    def _echo(client: socket.socket) -> None:
        with closing(client):
            while True:
                try:
                    payload = client.recv(4096)
                    if not payload:
                        return
                    client.sendall(payload)
                except OSError:
                    return

    def close(self) -> None:
        self.closed.set()
        self.listener.close()
        self.thread.join(timeout=1.0)


def _wait_for(predicate: object, timeout: float = 2.0) -> bool:
    check = predicate
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if callable(check) and check():
            return True
        time.sleep(0.01)
    return False


@pytest.fixture
def echo_server() -> Iterator[_EchoServer]:
    server = _EchoServer()
    try:
        yield server
    finally:
        server.close()


def test_postgres_endpoint_requires_uri_and_explicit_host() -> None:
    assert _postgres_endpoint("postgresql://user:secret@db.internal:5433/plugpull") == (
        "db.internal",
        5433,
    )
    with pytest.raises(ValueError, match="URI DSN"):
        _postgres_endpoint("host=db.internal dbname=plugpull")
    with pytest.raises(ValueError, match="query parameters"):
        _postgres_endpoint("postgresql://db.internal/plugpull?host=other")


def test_dsn_is_rewritten_to_proxy_without_losing_auth_or_options(echo_server: _EchoServer) -> None:
    proxy = PostgresTcpFaultProxy("127.0.0.1", echo_server.port).start()
    try:
        rewritten = _dsn_through_proxy(
            "postgresql://user:secret@db.internal:5433/plugpull?sslmode=disable",
            proxy,
        )
        assert rewritten.startswith("postgresql://user:secret@db.internal:")
        assert "/plugpull?sslmode=disable&hostaddr=127.0.0.1" in rewritten
        assert ":5433/" not in rewritten
    finally:
        proxy.close()


def test_proxy_forwards_tcp_and_records_bytes(echo_server: _EchoServer) -> None:
    proxy = PostgresTcpFaultProxy("127.0.0.1", echo_server.port).start()
    try:
        with socket.create_connection(proxy.address, timeout=2.0) as client:
            client.settimeout(2.0)
            client.sendall(b"plugpull-probe")
            assert client.recv(64) == b"plugpull-probe"
        assert _wait_for(lambda: int(proxy.snapshot()["active_connections"]) == 0)
        snapshot = proxy.snapshot()
        assert int(snapshot["accepted_connections"]) == 1
        assert int(snapshot["bytes_client_to_server"]) > 0
        assert int(snapshot["bytes_server_to_client"]) > 0
        proxy.set_latency_ms(4.5)
        assert float(proxy.snapshot()["latency_ms_per_forwarded_chunk"]) == 4.5
        with pytest.raises(ValueError, match="latency_ms"):
            proxy.set_latency_ms(-1)
    finally:
        proxy.close()


def test_proxy_rejects_new_connections_during_outage(echo_server: _EchoServer) -> None:
    proxy = PostgresTcpFaultProxy("127.0.0.1", echo_server.port).start()
    try:
        proxy.block_new_connections()
        with socket.create_connection(proxy.address, timeout=2.0) as client:
            client.settimeout(2.0)
            with suppress(OSError):
                client.sendall(b"should-not-forward")
            with suppress(OSError):
                client.recv(16)
        assert _wait_for(lambda: int(proxy.snapshot()["blocked_connections"]) == 1)
        proxy.allow_new_connections()
        with socket.create_connection(proxy.address, timeout=2.0) as client:
            client.settimeout(2.0)
            client.sendall(b"restored")
            assert client.recv(16) == b"restored"
    finally:
        proxy.close()


def test_proxy_resets_an_active_tcp_connection(echo_server: _EchoServer) -> None:
    proxy = PostgresTcpFaultProxy("127.0.0.1", echo_server.port).start()
    client = socket.create_connection(proxy.address, timeout=2.0)
    try:
        client.settimeout(2.0)
        client.sendall(b"active")
        assert client.recv(16) == b"active"
        assert _wait_for(lambda: proxy.active_connections == 1)
        assert proxy.reset_active_connections() == 1
        with suppress(OSError):
            assert client.recv(16) == b""
        assert _wait_for(lambda: proxy.active_connections == 0)
        assert int(proxy.snapshot()["reset_connections"]) == 1
    finally:
        client.close()
        proxy.close()


def test_v10_config_validates_instances_and_latency() -> None:
    config = PostgresNetworkFaultsV10Config(
        postgres_dsn="postgresql://localhost/plugpull",
        instances=(2, 4),
    )
    assert config.instances == (2, 4)
    with pytest.raises(ValueError, match="instances"):
        PostgresNetworkFaultsV10Config(
            postgres_dsn="postgresql://localhost/plugpull",
            instances=(1,),
        )
    with pytest.raises(ValueError, match="proxy_latency_ms"):
        PostgresNetworkFaultsV10Config(
            postgres_dsn="postgresql://localhost/plugpull",
            proxy_latency_ms=101,
        )


def test_schema_name_is_postgres_safe_and_within_identifier_limit() -> None:
    schema = _schema_name("0123456789abcdef", 2, "recovery_outage_retry", 32)
    assert schema.startswith("ppv10_")
    assert len(schema) <= 63
    assert schema.replace("_", "").isalnum()


def test_outage_wave_requires_every_worker_to_fail_with_evidence() -> None:
    records = [
        {"status": "error", "exit_code": 1, "error": "OperationalError: connection reset"},
        {"status": "error", "exit_code": 1, "error": "OperationalError: connection reset"},
    ]
    assert _outage_wave_valid(records, 2) == (True, [])
    passed, errors = _outage_wave_valid([{"status": "committed", "exit_code": 0, "error": None}], 1)
    assert not passed
    assert "network_outage_did_not_fail_every_worker_operation" in errors
    assert "worker_unexpectedly_succeeded_during_connection_outage" in errors


def test_claim_outage_ledger_check_accepts_intended_baseline_without_mutation() -> None:
    snapshot = {
        "state": "INTENDED",
        "version": 1,
        "fence": 0,
        "attempt_count": 0,
        "budget": {"held": 42.0, "consumed": 0.0, "limit": 84.0},
        "budget_holds": [{"status": "HELD", "amount": 42.0}],
        "events": [{"event_type": "INTENT_RECORDED"}],
    }
    assert _claim_outage_ledger_differences(snapshot, dict(snapshot)) == []


def test_claim_outage_ledger_check_detects_attempt_or_event_mutation() -> None:
    before = {
        "state": "INTENDED",
        "version": 1,
        "fence": 0,
        "attempt_count": 0,
        "budget": {"held": 42.0, "consumed": 0.0, "limit": 84.0},
        "budget_holds": [{"status": "HELD", "amount": 42.0}],
        "events": [{"event_type": "INTENT_RECORDED"}],
    }
    after = {**before, "state": "EXECUTING", "version": 2, "fence": 1, "attempt_count": 1}
    assert _claim_outage_ledger_differences(before, after) == [
        "state",
        "version",
        "fence",
        "attempt_count",
    ]


def test_claim_outage_ledger_check_rejects_noncanonical_initial_state() -> None:
    snapshot = {
        "state": "PENDING",
        "version": 0,
        "fence": 0,
        "attempt_count": 0,
        "budget": {},
        "budget_holds": [],
        "events": [],
    }
    assert _claim_outage_ledger_differences(snapshot, dict(snapshot)) == [
        "baseline_state_not_intended"
    ]


def test_probe_backend_pid_reads_worker_ready_marker(tmp_path) -> None:
    marker = tmp_path / "ready.json"
    marker.write_text('{"pid": 123, "backend_pid": 456}', encoding="utf-8")
    assert _probe_backend_pid(marker) == 456


def test_probe_backend_pid_rejects_invalid_marker(tmp_path) -> None:
    marker = tmp_path / "ready.json"
    marker.write_text('{"pid": 123, "backend_pid": "456"}', encoding="utf-8")
    with pytest.raises(MultiInstanceV9Error, match="valid backend PID"):
        _probe_backend_pid(marker)


def test_claim_outage_ledger_check_detects_event_journal_mutation() -> None:
    before = {
        "state": "INTENDED",
        "version": 1,
        "fence": 0,
        "attempt_count": 0,
        "budget": {"held": 42.0, "consumed": 0.0, "limit": 84.0},
        "budget_holds": [{"status": "HELD", "amount": 42.0}],
        "events": [{"event_type": "INTENT_RECORDED"}],
        "integrity": {"ok": True, "violations": []},
    }
    after = {**before, "events": [*before["events"], {"event_type": "EXECUTION_CLAIMED"}]}
    assert _claim_outage_ledger_differences(before, after) == ["events"]
