# Milestones

The [development graph](../workflows/development.toml) orders future work.
Every product milestone needs separate authorization. M0 is incomplete.
Local static evidence cannot establish a container build or hosted CI run.

| Milestone | Required exit evidence |
| --- | --- |
| M0 | Reproducible baseline, reuse and license review, actual validation image and hosted CI results |
| M1 | Frozen scope, threat model, independent acceptance and negative tests, task and API contracts, authorization and restore plan |
| M2a | Zero-token job, real isolation, consent, protected test driver, initial hard reservation, atomic dispatch, watchdog, revocation, security sleep and recovery proofs |
| M2b | Successful preflight and a separately authorized real provider run with observed login, capabilities, reconnect, cancellation and recovery |
| M3 | Isolated attempts, protected versions, real pull request and CI, rejected candidate and verified promotion |
| M4 | Reconciled usage, progress, quota windows, profiles, reset notices and bounded Boost |
| M5 | Task context, scoped assistant, explicit edits, manager failover and idempotent triggers |
| M6 | Matching live web and CLI observations, consent and data flows, model facts, reset status and actual Dot CLI decision evidence |
| M7 | Self-managed change, independent release checks, all 82 mandatory criteria, full regression and recovery drill |

M2 in the original matrix includes M2a followed by M2b. Both are required.
Complete M2a before any real worker or model call. M3 and M4 require M2b.
M5 also needs M4. M6 requires actual M1 through M5 results. M7 needs all
preceding milestones, including M0. A backup demonstration leaves V00-35 open.

Trace the final demonstration from a user requirement through research,
independent tests, zero-token and qualified live work, protected verification,
GitHub PR and CI, branch promotion, rollback and matching client observations.
Notify the user after full acceptance. Any outside pilot needs new clarification
and separate authorization.

## Later scope

Remote worker transport and mobile clients are outside v0.0. The offline
fencing contract still applies. Later work may extend storage, transfers,
marketplace, adaptive routing and the full Information Receiver. Research
full external agent adapters no earlier than v0.5. Keep unverified capabilities
disabled and label missing ones Unavailable.
