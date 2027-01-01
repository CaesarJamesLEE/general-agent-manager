# Task and attempt contract

A task carries project and task IDs, parent and dependency IDs, goal, prohibited
changes, approved requirement and acceptance revisions, priority, deadline,
weight, role, tools, required context, and budget. Reject missing dependencies
and cycles. A task can enter the queue only when all prerequisites are accepted
and policy checks pass.

An attempt adds its ID, strategy, isolated branch and worktree, and test
revision. A run adds its ID, actor, process, provider session reference, and
timestamps. Separate process liveness from task progress. Move running work to
verification before acceptance. Keep rejection, failure, pause, cancellation,
and blocked reasons with evidence. Preserve prior attempts on retry.

A revision change invalidates only affected nodes and their dependent evidence.
Keep prior revisions and unaffected results available for review.

Before real dispatch, verify the candidate and test revisions, authenticated
operator and worker identity, scope, capability and current lease, sandbox,
bounded budget reservation, and independent stop and test paths. Commit
the state transition, reservation, idempotency key and outbox record together.
A prepared intent is not proof of a launched worker. Reconcile provider
session identifiers and actual receipts before retrying; if the outcome is
unknown and the old capability cannot be fenced, block replacement.

## Startup preflight

After independent M2a proof, verify actual Git, Docker, tmux and CI readiness,
authorized provider login, runtime capabilities, separation of inference
from tool egress, budget and required P0 controls. Record versions, scope,
observations and blockers without secrets. Missing prerequisites block the
affected dispatch. Report missing tools without installing them, changing
credentials, buying capacity or opening general network access.

Link each attempt to its base commit and each run to its lease generation,
provider handle and event cursor. Apply [consent](consent.md) on every
operation and the [lifecycle contract](lifecycle.md) for stops and wakeups.
Keep retries bounded within an attempt state machine outside the task DAG.
