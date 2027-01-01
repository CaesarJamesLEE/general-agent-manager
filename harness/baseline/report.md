# Initial repository audit

The starting point was an empty Git worktree at the repository root (`.`).
The only worktree had an unborn `stable` branch, SHA-1 object format, no tags,
no staged or tracked files, and no pending user edits. The local origin name
matched the project. Remote state and protection rules were not inspected.
The [capability inventory](capabilities.csv) separates observations from checks.

There was no application, dependency manifest, lockfile, harness, build,
workflow, license, or test command to inherit. No prior tests ran. The new
[offline commands](../scripts/README.md) define the reproducible bootstrap
check. Docker was unavailable on the audit host. Hosted checks and container
execution need independent evidence for the submitted commit. Neither a
product baseline nor any product performance measure exists.

## Reuse assessment

The checkout contains no Orca dependency graph. Before adopting any
[upstream material](../../THIRD_PARTY_NOTICES.md), record a licensed revision,
reproduce its own build and tests in isolation, and map the following edges.

| Candidate | Evaluation needed |
| --- | --- |
| Headless service, runs, sessions | Trace launch, persistence, event, cancel, and reconnect dependencies. Compare an adapter with using an existing CLI. |
| Monaco and shared diff code | Identify runtime, session, and Git imports before considering removal. Verify a replacement preserves shared behavior. |
| Git and navigation | Compare native Git and established search tools with embedded paths. Measure startup, memory, and regression impact. |

All three evaluations are pending. No upstream implementation was imported or removed.

## Recovery point

Use the first reviewed bootstrap commit as the initial restore point. Resolve
its ID from Git history and verify its tree and evidence before reuse. There is
no earlier project commit. For subsequent changes, record the starting commit,
working diff, and untracked user files privately. Stop on conflicts. Follow
the [restore playbook](../playbooks/restore.md) in isolation and preserve user
edits and failed-candidate evidence.
