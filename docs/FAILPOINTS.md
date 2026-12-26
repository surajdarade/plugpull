# Failpoint runtime

PlugPull failpoints are disabled by default. When disabled, `fp(name)` checks a
single boolean and returns without changing application behaviour.

## Crash-plan format

Set `PLUGPULL_FAILPOINTS` to a JSON file before starting the process:

```json
{
  "failpoints": [
    { "point": "intent.after_commit", "hit": 1, "action": "KILL" },
    { "point": "reconcile.*", "hit": 2, "action": "RAISE", "arg": "injected failure" },
    { "point": "provider.before_call", "hit": 1, "action": "DELAY", "arg": 0.25 }
  ]
}
```

`hit` is a one-based counter scoped to the concrete point and the current
process. Each configured rule fires only on that hit. A process restart resets
these counters; that is intentional and makes crash plans reproducible per
attempt.

Supported actions:

- `KILL`: calls `os._exit(137)`, bypassing cleanup and `finally` blocks.
- `RAISE`: raises `FailpointTriggered`; `arg` may specify the message.
- `DELAY`: sleeps for the positive number of seconds in `arg`.
- `FREEZE`: sends `SIGSTOP` to the current process. It requires POSIX and must
  be resumed externally with `SIGCONT`; the zombie-worker suite is Linux/Docker
  only. Windows raises `UnsupportedFailpointAction` rather than pretending to
  freeze the process.

A point may be exact (`intent.after_commit`) or a trailing wildcard group
(`compensate.*`). Duplicate `(point, hit)` entries and malformed plans fail at
startup. The environment variable is read once at module import. Tests and
embedding applications can use `configure_failpoints()` to install or disable
an in-memory plan directly.

## Catalogue discovery

`FailpointCatalog.scan(path)` parses Python source using `ast` and returns
literal `fp("...")` call sites. Calls with a dynamic first argument are listed
as unresolved references. The catalogue is used to verify that tests and crash
plans cover the actual named hooks rather than a manually maintained list.

The scanner intentionally does not execute source files. It currently detects
calls whose function is named `fp`, including attribute calls ending in `.fp`.

## Fault-model limits

`KILL` models process termination, not power loss. `FREEZE` models a suspended
process, not a network partition. Network faults are injected by the separate
effect oracle. A process-kill test does not prove power-loss durability.
