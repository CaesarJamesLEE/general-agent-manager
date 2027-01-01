# Run lifecycle and independent stop

The Core persists transitions and projects each state with its last confirmed
time and evidence. Distinguish process liveness, task completion and independent
acceptance. Offline describes lost contact. Unknown describes an unverified
outcome. Neither proves exit or success. Use the full
[state and timeout declarations](../policies/lifecycle.toml).

The independent supervisor records run ownership and watches heartbeats,
process groups, containers, cgroups and dedicated tmux sessions without a
model. Verify ownership before signaling. A terminal can disappear while
descendants survive. Never signal unrelated processes or sessions.

## Ordinary timeouts

Measure disconnect from the last verified worker heartbeat and pause from
entry into Paused. Closing a client alone does not disconnect a worker.
At equality neither timeout fires. User overrides replace the defaults and
persist through restart. Timer events must be idempotent.

| Condition | Required result |
| --- | --- |
| Disconnected for more than 3 minutes | Fail the attempt, signal termination, revoke all leases and access, and sever the old connection. Fence late heartbeats and writes. |
| Paused for more than 12 minutes | Preserve a trusted checkpoint. Send terminal `C-c` (Ctrl+C) or the equivalent interrupt to owned work. After a bounded grace period the supervisor forcibly stops survivors and ends owned tmux sessions. Verify exit and release CPU, memory and other execution resources. |
| Ordinary wake | An eligible event triggers fresh admission and checkpoint verification. Distinguish a resume from a new attempt. No periodic model polling. |

For reachable workers require verified termination. For an unreachable remote
worker, record termination as **Unknown**. Revoke every available local and
service-side grant, prove fencing of stale identities and reconcile external
effects and reservations before fresh dispatch. If safe isolation or the actual
effect cannot be established, block replacement. A local revocation cannot
attest remote termination. Exercise this boundary with offline doubles in v0.0.

Revocation takes effect immediately, including during a pause. Forcibly stop
interruptible work and verify termination. For irreversible work retain the
intent, obtain the actual receipt and report the result. Do not claim
cancellation while the outcome remains uncertain.

## Global security sleep

Any security incident takes precedence over all ordinary work. Block dispatch,
persist the global Security-Locked state, revoke all capabilities, stop all
current tasks across scopes and put every agent to sleep. Preserve the last
confirmed checkpoints, incident evidence, termination receipts or explicit
unknowns, and a mandatory durable user notification. Keep the independent
watchdog, policy enforcement and audit running.

Only the authenticated user may explicitly unlock **and** wake. Unlock alone
does not resume work. Require fresh admission. No agent, Dot, backup manager,
ordinary event, schedule, Unlimited setting, restart or restore can clear the
lock or wake an agent from security sleep.

## Trusted time and failure

Persist user-configured limits, UTC deadlines, time zone policy, boot identity,
timer origins, budget windows, reservations, revocations and security locks.
Use a trusted host monotonic or boot-time clock for elapsed time within a boot.
Only the trusted controller may manage these records. Reconcile after suspend,
power loss, clock changes, reconnect and reboot before work resumes. Rollback,
zone changes and uncertain time must never extend authority, create a quota
reset or permit a new high-risk grant. Fail closed on unverifiable expiry.

If disk, SQLite, audit, outbox or checkpoint persistence fails, stop new side
effects. Fencing and emergency stops must remain available. Preserve the last
confirmed state, warn the user and wait for storage recovery. Persist any
outstanding incident and warning as soon as possible. Missing lock or audit
evidence cannot establish a safe start. Verify [recovery](checkpoint.md) and
reconcile pending outcomes before resuming.
