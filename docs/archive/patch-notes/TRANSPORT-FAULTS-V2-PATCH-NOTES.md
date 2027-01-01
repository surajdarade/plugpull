# PlugPull Transport Faults v2 — Overlay Notes

## What changed

- Added `plugpull.harness.transport.TcpFaultProxy`, a loopback-only HTTP/1.1
  proxy that forwards the marked request to the Effect Oracle, reads its full
  response, and performs an abortive downstream TCP close (`SO_LINGER=0`) only
  after a successful upstream response.
- Updated the crash worker to identify a real socket disconnect rather than
  accepting the Oracle's HTTP 599 simulation marker.
- Updated the controller to require both the worker's disconnect observation
  and a proxy event for the same logical ID with a successful upstream status.
- Configured the Oracle's default fault to `none` for the comparison. The
  Oracle's truth should therefore record `fault_mode=none`, `outcome=COMMITTED`,
  and `response_status=200` for the initial request.
- Bumped the harness report schema to version 2 and added per-scenario proxy
  transport evidence.
- Added unit and integration regression coverage and updated the harness docs.

## Files in this overlay

- `CHANGELOG.md`
- `README.md`
- `docs/CRASH_HARNESS.md`
- `docs/EFFECT_ORACLE.md`
- `docs/TRANSPORT_FAULTS_V2.md`
- `src/plugpull/harness/controller.py`
- `src/plugpull/harness/transport.py`
- `src/plugpull/harness/worker.py`
- `tests/integration/test_crash_harness.py`
- `tests/unit/test_tcp_fault_proxy.py`

## Validation performed in the build container

- Python compilation: passed.
- New proxy unit tests plus end-to-end crash-harness test: 4 passed.
- Full locally runnable suite excluding the Hypothesis property-test module:
  127 passed.
- The build container did not have Hypothesis, Ruff, or Mypy installed. Ruff,
  Mypy, import-linter, and the complete Hypothesis suite still need to be run in
  the project's Windows virtual environment.
- The TCP reset integration test passed on Linux. The Windows-specific
  `SO_LINGER` structure layout is implemented, but its real socket behavior
  still needs local Windows verification.

## Deliberate limitations

This is a deterministic local fault proxy, not a general-purpose proxy. It
supports HTTP only, one HTTP/1.1 request per connection, Content-Length request
framing, and the `/refunds` endpoint. It does not yet inject request-side packet
loss, partial body writes, latency distributions, HTTPS faults, or arbitrary
network partitions.
