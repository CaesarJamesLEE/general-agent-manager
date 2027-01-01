# Working on GAM

Read the [harness index](harness/index.md) and [current requirements](harness/specs/requirements.md).
Load only the assigned role, dependencies, policies, and relevant evidence.

- Phase 0 permits harness maintenance and checks. Product work and outside projects require separate authorization.
- Preserve user changes. Verify the baseline and scope before editing. Isolate each future implementation attempt in its own branch and worktree.
- Require independent acceptance tests first. Protect their criteria, evidence, and revision from candidate edits.
- Use approved tools within hard limits. Do not add paid services, credentials, or unreviewed dependencies.
- Run the [offline checks](harness/scripts/README.md). Require evidence for every applicable gate before promotion. Preserve failed candidates for safe recovery.

Report task, attempt, status, changes, tests, evidence, blockers, and next step.

The preferred future v0.0 General Manager is OpenAI Dot through the standard
[local CLI contract](harness/specs/decisions/0002-dot-manager.md).
The Core owns policy enforcement. Do not implement or enable external
Agent Adapters, activate Dot schedules, or grant credentials during Phase 0.

P0: before the first line of each product change, define its risk, trust
boundary, independent acceptance and negative tests, and restore point.
Implement security controls and tests with the capability, not after it.
No untrusted input, including Manager output, grants authority. Do not
weaken or omit applicable tests to save tokens. Follow the
[quality and security plan](harness/specs/quality-security.md).

Before the first real worker, prove the offline P0 admission, default-deny
sandbox, trusted test execution, transactional dispatch, budget reservation,
and independent stop/fencing paths. See
[decision 0004](harness/specs/decisions/0004-runtime-safety.md).
An unknown external outcome is not a reason to retry blindly.
