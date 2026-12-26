# Open questions

Record unresolved implementation questions here instead of silently choosing behaviour.

| ID | Question | Impact | Owner | Status |
|---|---|---|---|---|

## Storage conformance v1 follow-ups

- Confirm whether the immutable UUIDv5 namespace selected in ADR 0001 should
  be registered as the project's permanent namespace before publishing any
  public alpha or allowing external ledgers.
- Decide whether keyed providers may authorize `UNKNOWN -> INTENDED` before
  the generic settle window expires, with explicit evidence of key TTL and
  provider deduplication guarantees.
- Define schema migration policy before the first released database format.
- Confirm whether integrity verification should require every event stream to
  be hash chained in v0.1 or retain hash chaining as a later hardening step.
