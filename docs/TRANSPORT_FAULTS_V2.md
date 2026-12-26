# Transport Faults v2 — Post-Commit TCP Reset

## Objective

Exercise the ambiguous-outcome window with a transport failure that is visible
at the client socket rather than an application-level fault response.

## Topology

```text
SUT worker
    |
    | HTTP POST /refunds
    | X-PP-Transport-Fault: drop_response_after_commit
    v
PlugPull TCP fault proxy (127.0.0.1:ephemeral)
    |
    | forwards request; strips the private fault-control header
    v
Effect Oracle
    |
    | commits effect and returns HTTP 200 COMMITTED
    v
TCP fault proxy
    |
    | receives complete upstream response
    | sets SO_LINGER=(on, 0), closes downstream socket
    | sends TCP RST; forwards zero response bytes
    X
SUT worker observes connection reset
    |
    v
Harness controller kills worker and starts recovery worker
```

The Oracle is not configured with `drop_response_after_commit` for this test.
Its ground-truth request record must say `fault_mode=none`, `outcome=COMMITTED`,
and `response_status=200`. The proxy event must say
`action=tcp_rst_after_upstream_success`, `upstream_status=200`, and
`downstream_response_bytes=0`.

## Acceptance criteria

For both naive and protected scenarios:

1. The Oracle has one initial request for the logical refund.
2. The Oracle commits the initial refund successfully.
3. The proxy records a successful upstream HTTP response before resetting the
   worker-facing TCP connection.
4. The worker observes a transport disconnect and emits its crash-point event.
5. The controller kills the worker process externally.

After recovery:

- Naive must have two Oracle requests and two provider effect instances.
- Protected must have one Oracle request and one provider effect instance.
- Both scores are computed exclusively from `/admin/truth`.

## Implementation boundaries

`TcpFaultProxy` is a small harness-only reverse proxy, not a production HTTP
proxy. It binds to loopback, supports HTTP/1.1 with Content-Length request
framing and one request per connection, and currently targets `POST /refunds`.
It does not support HTTPS, chunked request bodies, or general packet loss.
The reset is a real TCP abortive close at the proxy-to-worker socket boundary;
it is not a kernel panic, host power loss, or network-path fault between the
proxy and Oracle.

The current deterministic comparison establishes one response-side transport
fault after an upstream success. Reconciliation lookup auditing and the broader
crash-point/provider-contract matrix remain later milestones.

## Local execution

The CLI contract is unchanged. Start the Oracle, then run the harness:

```powershell
# Terminal 1
$env:PLUGPULL_ORACLE_DB = "$PWD\oracle-ground-truth.sqlite3"
.\.venv\Scripts\python.exe -m plugpull.sim.oracle

# Terminal 2
.\.venv\Scripts\python.exe -m plugpull.harness `
    --oracle-url http://127.0.0.1:8765 `
    --work-dir .\plugpull-runs
```

A successful v2 `report.json` has `schema_version: 2` and
`transport_mode: "tcp_rst_after_upstream_success"`. Each scenario includes a
`transport_event` proving the upstream response was successful and zero response
bytes were sent to the worker. The Oracle truth record independently confirms
`fault_mode: "none"`, `outcome: "COMMITTED"`, and `response_status: 200`.
