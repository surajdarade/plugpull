# Storage failpoint integration

The SQLite storage adapter now accepts named crash boundaries for selected
durable operations. These hooks are opt-in: with no crash plan configured,
the failpoint controller returns immediately.

## Transaction semantics

Each instrumented transaction has three boundaries:

- `*.before_txn`: before `BEGIN IMMEDIATE`; no write has begun.
- `*.mid_txn`: after the operation's SQL and journal writes but before commit;
  a raised failpoint rolls the transaction back.
- `*.after_commit`: after SQLite has committed; a raised failpoint does not
  undo the durable state. This models a lost acknowledgement.

## Instrumented operations

- Run admission: `run.begin.*`
- Intent recording: `intent.*`
- Policy persistence: `policy.*`
- Execution claim: `claim.*`
- Execution completion: `complete.*`
- Lease expiry: `sweeper.*`
- Reconciliation claim: `reconcile.*`
- Reconciliation resolution: `reconcile.*`
- Approval request: `approval.*`

The `exec.before_provider_call`, `exec.after_request_sent`, and
`exec.after_provider_response` hooks belong in the executor/provider adapter
when that layer is implemented. They are intentionally not simulated inside
the storage adapter.

## Example crash plan

```json
{
  "failpoints": [
    {
      "point": "intent.after_commit",
      "hit": 1,
      "action": "KILL"
    }
  ]
}
```

Set `PLUGPULL_FAILPOINTS` to the plan file before starting the process. The
plan is loaded once at failpoint-module import/startup.
