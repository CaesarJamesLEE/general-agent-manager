# Event envelope, version 1

The [synthetic example](../fixtures/handoff.toml) pairs an event with a
referenced handoff. A version 1 event requires `schema_version`, `event_id`,
`source_event_id`, `sequence`, `scope`, `task_id`, `attempt_id`, `run_id`,
`source`, `event_type`, `observed_at`, and `payload_ref`. IDs and references
are nonempty strings. Use a positive integer sequence and a UTC timestamp.
Order events within the source and run. Deduplicate by scoped source, run,
and source event ID. Reject ambiguous conflicts and reconcile gaps before
advancing the durable cursor.

Future events cover run lifecycle, tool activity, usage, quota, budget, profile,
handoff, gate, and CI results. Only a confirmed user edit may cause the
assistant to submit `requirements.changed`. Include a unique change ID,
instruction reference, scope, time, and both revisions. The manager processes
it once. Routine queries use stored data and produce no manager event.

## General Manager decision events (planned)
A scoped decision request has a unique ID, evidence digest, and revision.
A receipt binds authenticated operator identity, role, scope, request ID,
lease generation, outcome, and observed time. Deduplicate identical receipts;
reject stale leases, unauthorized actions, conflicting outcomes, and mismatched
scope/revisions. Reconcile pending decisions before recording a lease change.
Status queries do not dispatch tasks or wake an agent.

Use a transactional outbox for events emitted with local state changes and a
deduplicated inbox for received events. Commit the state, reservation and
outbox atomically. Deliveries may repeat; consume idempotently. Preserve the
intent and external operation reference; external effects cannot be assumed
exactly once. Resolve unknown outcomes using verified evidence rather than
repeating an unconfirmed write. Only trusted sources can attest a test verdict,
revocation, or release receipt.

## Mandatory notifications

Always audit high-risk actions, including those already authorized. Commit
a pre-execution notification to the durable outbox with the intent before
any effect. Persist a result event with the observed outcome afterward,
including failure, denial, interruption or Unknown. Link later reconciliation
to the same operation. Preserve original time, event and operation IDs,
scope and consent revision. Security incidents require a durable user alert.

Delivery never grants authority. A notification transport outage alone
cannot veto an otherwise authorized and safe operation with durable evidence.
Deduplicate and deliver the backlog on reconnect, without replaying the action.
If required evidence cannot be persisted, [block side effects](lifecycle.md).
Users may customize timing, content, intervals, milestones and daily reports
without suppressing mandatory notices or audit. See the
[notification policy](../policies/notifications.toml).
