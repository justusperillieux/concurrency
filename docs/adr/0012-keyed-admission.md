# ADR 0012: Keyed admission

| Field | Value |
|---|---|
| Status | Proposed |
| Date | 2026-12-11 |
| Deciders | Justus Perillieux |
| Supersedes | — |
| Related | ADR-0006, FR-CONC-36, FR-CONC-37 |

## Context

Callers need independent token budgets and concurrency limits per tenant or
resource. The set of keys changes over time. Removing an entry prematurely
could restore tokens or allow a second set of concurrent permits.

## Considered options

- Keep a permanent entry for each key. This preserves limits but retains keys
  after their work ends.
- Expire by time since last use alone. A stale entry can still have outstanding
  work or a partially depleted token budget.
- Remove state only when a new entry would enforce exactly the same limits.

## Decision

Use the existing FIFO token bucket for each key of KeyedLimiter. Require a
positive refill rate, and let the caller prune idle buckets once their tokens
have fully replenished. A reference held by each acquisition prevents pruning
while a caller is using or waiting on the bucket. Pruning needs no background
worker and the caller controls when the scan runs.

Use a fixed-capacity Adaptive limiter for each key of KeyedSemaphore. Keep a
reference for every waiter and acquired permit. Return an idempotent release
function, and remove the entry when its last reference is returned.

Keys must be valid Go map keys and must compare equal to themselves.

## Consequences

Different keys have independent limits. Cancellation releases waiter
references. Callers with transient rate-limit keys can schedule periodic
pruning alongside their own lifecycle. Semaphore entries are cleaned up
automatically after all callers release or cancel.
