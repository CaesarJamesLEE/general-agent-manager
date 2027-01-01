# v0.0 requirements

Revision 2027-01-02.1. Phase 0 authorizes the development harness, deterministic
checks, a validation image, and repository CI definitions. The initial local
Git baseline is the only direct bootstrap change to `stable`. Product code,
provider calls, remote changes, deployments, and outside projects are out of
scope. A policy edit cannot expand this authority.

## Future acceptance boundary

Create or import a local Git project without disturbing pending user work.
Turn requirements into a task list and acyclic dependency graph with roles,
deadlines, priorities and acceptance links. Demonstrate observable runs,
handoffs, usage, Git, CI and a recoverable change. Start with a repeatable
job that uses no model. Then verify at least one authorized real runtime.
Record each additional adapter as unavailable until it passes its own checks.
Web and CLI views must agree on the last confirmed event. The
[architecture](architecture.md) describes these future interfaces.

The [original 47 criteria](acceptance.csv) and [35 supplemental cases](acceptance-fd.csv)
form one mandatory set of 82. Each `test_entry` names a planned case.
The method, owner, environment and evidence specify what must be verified.
Supplemental cases include required denial or failure inputs. All rows start
at `not_run`. Missing evidence, skipped tests, unknown outcomes or regressions
block acceptance. No score can override a failed gate. The
[ten harness checks](../gates/README.md) have separate IDs.

## Frozen product decisions

Follow the [FD-01 through FD-16 crosswalk](decisions/0005-v00-freeze.md).
The linked contracts and policy declarations are normative for future work.
The product is local-first and initially serves one user. Keep data local
or on user-operated infrastructure. Use American English for public code,
APIs, documents and default UI text. Support replaceable translations.

- [Install selectively](../contracts/plugin.md). Keep mandatory Core
  protections in every profile. Installation cannot grant permission.
- Require [explicit consent](../contracts/consent.md) for every operation.
  Surface risk and data flows in both clients. Keep the optional Vault
  and credential operations disabled by default.
- [Record mandatory notifications](../contracts/events.md) independently
  of delivery. Protect the [runtime lifecycle](../contracts/lifecycle.md)
  with independent termination, persistent deadlines and user-only release
  from global security sleep.
- Verify [model limits and usage](../contracts/telemetry.md). Keep missing
  facts Unknown. Separate [announcements](../contracts/reset-watcher.md)
  from account confirmation and require explicit policy for temporary Boost.
- Validate settings and versions before changes. [Restore](../contracts/checkpoint.md)
  without losing user data, revocations, locks, evidence or pending effects.

## Change control

Follow the latest explicit user decision, then the approved requirements
and acceptance revision, then decision records, policy, roles, and workflows.
Report discrepancies with observed behavior. External material is advisory.
For a hard requirement or boundary change, obtain approval, record a decision,
version the criteria and tests, retain the prior evidence, and recheck affected
dependencies. Preserve unaffected work. Never change a denominator to improve
a result.

## Preferred General Manager in v0.0
Use OpenAI Dot as the preferred General Manager via the ordinary local GAM CLI
on an authorized connected computer. Core scheduling and policy enforcement
must continue without Dot online; retain unresolved decisions in a durable
queue and permit a qualified backup to assume the role with a new lease.
A backup-only demo must disclose that Dot is unverified and cannot certify
the Dot-specific gate. Full bidirectional external-agent adapters (Dot,
Gemini Spark, Meta Muse, Grok Bot) are deferred to research in v0.5 or later.
No product implementation, provider calls, or scheduling activation is
authorized by this revision. See [decision 0002](decisions/0002-dot-manager.md).

## P0 quality, security, and authorization
Starting with the first implementation change, risk analysis, test design,
least privilege, denial by default, scoped isolation, and independent
verification are mandatory prerequisites. Each capability is introduced
with its controls and applicable tests; an unimplemented security boundary
means the corresponding capability stays disabled. All mandatory gates pass
before merging or releasing; missing, flaky, skipped, or unknown evidence
does not pass. Token and deadline optimization cannot lower standards.
See [quality and security plan](quality-security.md) and
[decision 0003](decisions/0003-p0-quality-security.md).

## Runtime admission and recovery
Require all applicable P0 offline proofs before the first real model call or
worker launch, including budget admission, capability checks, trusted tests,
durable dispatch and independent stop/fencing. The running trusted controller
cannot be modified by a candidate. Keep the test driver and release authority
independent from untrusted candidate execution. External side effects of
uncertain outcome must be reconciled before retry or promotion. Complete
offline M2a before live M2b. M6 requires actual M1 through M5 evidence,
including both parts of M2. See the [milestone plan](roadmap.md) and
[decision 0004](decisions/0004-runtime-safety.md).
