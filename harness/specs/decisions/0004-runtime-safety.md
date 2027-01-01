# Decision 0004. Verify safety before real runtime admission
Accepted architecture correction, revision 2027-01-01.4. This is a
specification revision only. It does not authorize implementation or deployment.

- M6 now depends on M1, M2, M3, M4, and M5 because the client and Dot
  verification requires actual runtime, CI, usage and decision evidence.
- M2 starts with a zero-token gate: auth/scope; verified sandbox; initial
  hard budget and reservation; durable transaction and independently
  verified watchdog/stop/fencing; protected test driver. Only afterwards may
  a scope-authorized, capability-qualified real agent run. Full dynamic
  telemetry and profile features remain M4; missing proof never grants access.
- State, reservation, idempotency and outbox are atomic in SQLite. Receipts
  use a deduplicated inbox. External actions are not a distributed SQLite
  transaction: reconcile the external reference and outcome before retry.
  An ambiguous action remains unknown. Fence stale identities before safe
  replacement; if safety cannot be established, block the affected operation.
- Separate owned tmux terminal access from independently supervised process
  groups and containers. The optional model transport is not worker network
  authority. No raw credential export. Trusted control plane verifies every
  scope, lease, capability and budget; an independent supervisor can revoke
  and terminate runs without a model.
- The installed trusted controller, authorization store, acceptance, driver,
  CI/release authority, and audit evidence are outside candidate worktrees.
  A candidate can propose an update but cannot modify or promote itself.
  Authenticate local CLI/API callers and verify browser origin. Preserve and
  revalidate snapshots, consent and external state during recovery.
- Offline simulated provider, injectable clock and fault scenarios test
  ordering, crashes, duplicate events, revocation, replay, races and unknown
  outcomes without model calls.

V00-43 through V00-47 verify this correction. All prior acceptance
criteria are retained and all product statuses remain not_run.

References: [Transactional Outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html),
[FoundationDB simulation](https://apple.github.io/foundationdb/testing),
[SQLite Backup API](https://www.sqlite.org/backup.html),
[Codex platform](https://developers.openai.com/blog/codex-as-a-platform).
