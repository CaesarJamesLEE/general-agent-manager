# Local architecture requirements

The planned core owns identity and scope, task dependencies, policy and
budget enforcement, mandatory gates, event ordering, recovery, and brokered
access. It keeps transactional state and replay cursors in local SQLite.
Store large artifacts separately with scoped references and integrity hashes.
Back up state before any versioned migration and verify rollback.

- A workspace contains projects. A task belongs to one project. Each strategy
  gets its own attempt, worktree, and evidence. A run links that attempt to
  an agent, process, and provider session. Model selection is independent of role.
- Normalize, redact, and deduplicate events before durable storage. Derive
  snapshots from confirmed events. The planned web and CLI clients share a
  versioned API and resumable event stream. Check permissions on every request.
- Keep runtime, providers, Git, CI, context, scheduling, and presentation
  replaceable behind the [plugin contract](../contracts/plugin.md). Use existing
  command-line tools where possible. Every plugin has the same isolation rules.
- Plan locally by dependency readiness, priority, deadline, resources, and
  available budget. Prefer deterministic command execution. Require an
  idempotency key for each timer or event action, bounded retries, and new
  evidence before retry. Mark a lost connection unknown and reconcile before
  attempting a restart.

The future demonstration covers tasks, runs, handoffs, Git history, CI,
harness and skill versions, usage, progress, and ETA. Remote workers, mobile
clients, a marketplace, and automatic optimization are outside v0.0.

## Core and replaceable components

The Core, independent watchdog, privileged brokers and protected test driver
are trusted components outside candidate control. Keep identity, scope,
authorization, durable locks, transactions, admission, hard budgets, gates,
isolation and evidence protection in every [profile](../policies/installation.toml).
Official and community plugins share the same Docker sandbox and capability
contract. Neither can replace an enforcement boundary.

Use existing Git, diff, search, terminal and editor tools where available.
Evaluate headless runtime reuse against the [baseline](../baseline/report.md)
before adoption. Review third-party rights and dependencies separately.
Keep public verified cache entries read-only, workspace data private and
attempt writes isolated. Bound cache size, track eviction and protect recovery
pins. Keep versioned specifications and settings in Git. Store local state
in SQLite and reference scoped artifacts by ID and hash.

Separate provider, model version, role, runtime, operator and credential.
Prefer deterministic tools, then the least costly qualified model. Consider
scope, supported capabilities, measured quality, latency, retries, cost and
deadlines. Prefer Codex for the first authorized live qualification. No
provider or external agent adapter is enabled here.

## Local clients

Expose replaceable functions through a versioned CLI and REST API with
resumable server-sent events by event ID. Reserve WebSocket for bidirectional
terminal sessions. Allow scripts and editors to use the same authenticated
interface without requiring a specific language or SDK.

Offer configurable dashboard widgets and per-device layouts. Display the
project, task DAG, deadlines, roles, handoffs, tools, Git graph, CI, tests,
security gates, versions, usage, ETA and observation times. Include
[consent and data flows](../contracts/consent.md), capabilities, notifications
and [model facts](../contracts/telemetry.md). Show only in-scope evidence.

Use SVG in the GUI, supported graphics protocols in compatible terminals
and ASCII graph fallback. Default to Nerd Font with a Unicode fallback.
Offer a custom dark Cyberpunk theme, Tokyo Night, One Dark, web themes and
custom CSS. Start with editable VS Code-style bindings and Vim mode off
until confirmed. Use en-US as the canonical locale and editable TOML or
CSV translations. Keep editing in the user's chosen editor.

## General Manager operator
Dot uses the same versioned local CLI/API boundary as an authorized operator,
not a special provider runtime or required network dependency. The Core stores
decision requests, scoped evidence references, current manager lease, and
receipts. Project managers continue safe ready work. Dot reads concise
summaries on demand or through an explicitly authorized bounded schedule/event
if supported; there is no assumed inbound Dot API. Deterministic tests,
telemetry, quota polling, and scheduling stay in the Core.
A qualified backup receives an exclusive generation-numbered lease after
reconciliation. Stale leases reject writes. Scope, authorization, capability,
budget and acceptance constraints cannot be overridden by any manager.
Unsupported or unobservable Dot capability and usage remain unknown.
See [decision 0002](decisions/0002-dot-manager.md).

## P0 trust and network boundaries
Treat all model outputs, tool arguments, issues, external artifacts and
retrieved pages as untrusted. Workers and plugins start without general
network access. Grant an explicit scoped typed operation to an independent
broker only after validating its authorization, data classification,
destination, limits and capability. Separate information retrieval,
dependency acquisition, Git/CI and inference operations. No raw proxy,
shared host socket, credential export or arbitrary upload. Network
retrieval is cache-first when authorized: deterministic scoped indexing,
freshness, provenance, redaction and minimal evidence; no writeable shared
agent communication channel. Full retrieval and adaptive summaries are
later work; the v0.0 boundary must deny undeclared egress now.
See [quality and security plan](quality-security.md).

## Trusted runtime and atomic admission
The installed, trusted controller and watchdog are outside candidate worktrees.
Separate operator, worker runtime, provider transport, test driver, and scoped
brokers. Local clients are authenticated; local browser requests are restricted
by explicit origin/account and scope. A worker's model connection never grants
its tools network access or raw credentials. No candidate may edit the running
control plane, policy, protected tests, evaluator, release keys, or active logs.

The first real provider dispatch requires independent offline proof of
authenticated scope, capability and sandbox restrictions, finite reservation
against a verified budget upper bound, transactional dispatch, independent
stop/fencing, and trusted test execution. Unknown limits or unavailable
isolation disable the affected provider or capability. Full telemetry follows
later; admission is not deferred until M4.

Use a single SQLite transaction for task and run state, lease generation, reservation,
idempotency record and outbox entry. Consumers deduplicate inbox receipts.
External side effects cannot be atomically committed with SQLite; reconcile
verified provider handles and observed outcomes before retrying. An ambiguous
outcome remains unknown, and unsafe replacement remains blocked until fenced.
The independent supervisor tracks owned process groups/containers and can
interrupt and terminate them without consulting a model. Revoke grants and
network capability before quarantine, preserve durable evidence, and verify
termination. A lost remote acknowledgement cannot prove termination.

Use deterministic virtual clocks, fake providers and fault injection to verify
ordering, duplicate events, crash windows, budget races and lease changes.
Use an independent black-box driver for protected cases. See
[decision 0004](decisions/0004-runtime-safety.md).
