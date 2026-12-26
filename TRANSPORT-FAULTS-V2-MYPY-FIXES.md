# PlugPull Transport Faults v2 — Mypy Fixes

This small follow-up corrects two strict typing findings in
`src/plugpull/harness/transport.py` without changing runtime behavior:

- `_logical_id` now returns a local value only after `isinstance(..., str)`
  narrows the JSON value from `Any` to `str`.
- `TcpFaultProxy.url` explicitly narrows the first two server-address tuple
  elements to `str` and `int` before formatting the URL. The listener is
  configured with an IPv4/hostname `(host, port)` address.

No socket options, fault timing, request forwarding, response suppression, or
controller behavior are changed.
