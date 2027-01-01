# Checkpoint and resume

Record workspace, project, task, attempt, run, branch, worktree, commit, pending
changes, requirement and test revisions, completed steps, evidence, context
references, event cursor, open reservations, and the last confirmed process
state. Keep sensitive material in authorized local storage.

Before resuming, verify scope, integrity, permissions, and compatibility.
Reconcile the original process and event cursor first. A lost connection
leaves state unknown. Do not launch a duplicate. On provider change, check
capacity and capability again and reconstruct minimal context from verified
records. Label a new attempt explicitly if the prior session cannot resume.

Preserve pending decision IDs, the evidence references, the last confirmed
cursor, and lease generation on manager loss. Reconcile prior receipts,
invalidate the old lease, and transfer only unresolved decisions to a
qualified backup. Reject stale offsets and duplicate writes.

Use the SQLite consistent backup API. Bind each checkpoint to commit, DB
schema, settings, policy, lease and consent versions, provider handle,
outbox/inbox cursors, pending operation IDs, reservations and receipts.
Verify integrity and external state before and after a restore.

On restart, power loss or reconnect, enforce the [persistent lock and
trusted deadlines](lifecycle.md) before ordinary events. Fence stale
capabilities, reconcile old processes and external side effects, and retain
revocations and consumed leases across rollback. Compare surviving evidence
and user data against the restore point. Block on incomplete recovery or
unknown safety. A checkpoint does not undo a remote write.
The independent supervisor can terminate owned runs even if the manager
or model is unavailable; preserve termination receipt or explicit unknown.
