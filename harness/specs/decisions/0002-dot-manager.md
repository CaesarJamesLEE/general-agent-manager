# Decision 0002. Prefer Dot as the v0.0 General Manager

Accepted requirement change, revision 2027-01-01.2. This changes the intended
operator, not implementation authorization.

- **Selected:** OpenAI Dot accesses the ordinary versioned GAM CLI on an
  authorized connected host. No special runtime, undocumented API, or
  privileged connector. A qualified backup uses the same CLI.
- **Responsibility:** Dot owns high-level priorities, project planning,
  material escalations, and decisions. The Core owns DAG state, deterministic
  scheduling, telemetry, quota, permissions, and gates. Project managers
  execute the approved tasks. Independent testers and merge gates retain
  authority. The scoped Assistant remains read-only except for explicit
  user requirement changes.
- **Contract:** Illustrative future commands: `gam decisions list`,
  `gam decisions show <id>`, and `gam decisions submit <id>`.
  Authenticate operator, scope, request ID, current revision, lease
  generation, and idempotency key. The Core denies unauthorized or stale
  writes. Do not wake a manager for routine polling. Use authorized on-demand
  or bounded scheduled/event checks where supported; no assumed direct
  inbound Dot API. Record actual/estimated/unknown usage separately.
- **Recovery:** One active manager lease per workspace. Preserve safe
  ready work and open decisions during loss. Reconcile previous receipts
  and issue a new generation to a qualified backup; reject stale writes.
  Reconcile before returning to Dot. Unavailable Dot is a disclosed
  limitation, not fabricated live evidence.
- **Deferred:** Research full External Agent Adapters for Dot, Gemini Spark,
  Meta Muse, and Grok Bot no earlier than v0.5. No new account access,
  API costs, automation or product implementation during bootstrap.
- **Acceptance:** V00-35 through V00-37 require actual evidence of the
  local Dot path, manager failover/fencing, and deterministic status with
  material escalation. No gate is passed by a documentation change.

Official reference: [Dot connected computers and apps](https://learn.chatgpt.com/docs/dots/computers-and-apps).
