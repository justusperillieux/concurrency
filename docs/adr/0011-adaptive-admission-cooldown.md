# ADR 0011: Adaptive admission during overload cooldown

| Field | Value |
|---|---|
| Status | Accepted |
| Date | 2026-12-11 |
| Deciders | Justus Perillieux |
| Supersedes | — |
| Related | ADR-0006, FR-CONC-29, FR-CONC-35 |

## Context

An adaptive limiter reduces concurrency after overload. Callers with other
ready work need a non-blocking admission check. Some downstream pools also
benefit from a pause before admitting replacement requests.

## Considered options

- Have every caller check an external cooldown. This requires coordination
  across callers and duplicates the FIFO decision.
- Check admission and cooldown in the limiter's existing critical section.
  A sleeping queue then needs a wakeup when the pause ends.

## Decision

Add TryAcquire using the same admission predicate as Acquire. An effective
overload starts a fixed pause when OverloadCooldown is configured. Feedback
from a permit in an already reduced generation continues to affect the limit
at most once per overload burst. Releasing a permit still records its outcome
while admission is paused.

Use one timer per limiter when cooldown prevents queued admission. Expiration
rechecks the limit and grants in FIFO order. Cancellation of the final waiting
call stops the timer.

## Consequences

Callers can choose different work when the downstream pool is busy. The zero
cooldown keeps the normal AIMD behavior. In-flight work may finish throughout
a cooldown.
