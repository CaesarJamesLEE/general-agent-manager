# Fixture policy

The [handoff example](handoff.toml) is synthetic. The validator checks only
its shape and cross-references. Rejection tests alter temporary copies.
Keep raw conversations, real credentials, and private logs out of fixtures.
Future traces require explicit approval, de-identification, and scope review.

## Planned replay cases

Use a fixed clock, deterministic ordering policy, expected observations,
and repeated offline runs with no model calls.

| Input | Expected observation |
| --- | --- |
| Duplicate or reordered events | Deduplicate and reorder by policy or reject without inventing causality. |
| Interrupted session or canceled run | Reconnect once, mark stale state unknown, verify process termination, and retain unsettled usage. |
| Cumulative or unavailable counters | Difference matching epochs only and pause on unbounded usage. |
| Simultaneous requests and manager reserve | Atomically exclude double spending and prevent worker access to reserved capacity. |
| Five-hour, weekly, or exceptional reset | Maintain daily use and verify each window before releasing capacity. |
| Expired boost or explicit Unlimited selection | Restore Normal on stale data and preserve all remaining limits. |
| Incompatible fallback or exhausted API limit | Reject, save state, and notify without bypassing authorization. |
| Scope violation or repeated requirement edit | Deny unauthorized access and apply each confirmed edit once. |
| Stale CI result | Block promotion of any different commit. |
| Single-use lease raced by two calls, then revoked | At most one effect. Deny spent and stale generations across restart. |
| Notification channel down, then outbox unwritable | Deliver delayed notices with original times. Block effects that lack durable evidence. |
| Elapsed time just below, exactly at and above 3 or 12 minutes | Trigger only above the configured limit. Repeat after a restart with user overrides. |
| Lost stop receipt and late remote heartbeat | Keep termination Unknown and block unsafe reassignment until fencing and reconciliation. |
| Incident, old snapshot and ordinary wake | Retain the global lock. Require authenticated user unlock, explicit wake and fresh admission. |
| Duplicated, amended and withdrawn announcements | Deduplicate by source revision. Credit only observed account capacity. Reevaluate Boost. |

These cases remain unimplemented. Replay evidence cannot substitute for a
live runtime, provider, sandbox, or CI check.
