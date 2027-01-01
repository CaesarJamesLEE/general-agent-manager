# Development harness

Start with the [requirements](specs/requirements.md), [configuration](harness.toml),
and [baseline](baseline/report.md). The current revision is 2027-01-02.1.
Only the [static checks](scripts/README.md) and the repository
[CI workflow](../.github/workflows/ci.yml) have executable definitions.
TOML describes constraints and plans. It cannot grant authority.

## Review a change

1. Confirm the [scope](policies/scope.toml), [permissions](policies/permissions.toml),
   and [engineering rules](principles/engineering.md).
2. Respect the [user's authority](roles/user.md). Choose the assigned role from
   [general manager](roles/general-manager.md),
   [project manager](roles/project-manager.md), [researcher](roles/researcher.md),
   [tester](roles/tester.md), [coder](roles/coder.md), [reviewer](roles/reviewer.md),
   and [assistant](roles/assistant.md).
3. Find the [architecture](specs/architecture.md), [roadmap](specs/roadmap.md),
   [original matrix](specs/acceptance.csv), [mandatory supplement](specs/acceptance-fd.csv),
   [decision crosswalk](specs/decisions/0005-v00-freeze.md) and [harness gates](gates/README.md).
4. Check [task](contracts/task.md), [event](contracts/events.md),
   [handoff](contracts/handoff.md), [checkpoint](contracts/checkpoint.md),
   [telemetry](contracts/telemetry.md), [plugin](contracts/plugin.md),
   [consent](contracts/consent.md), [lifecycle](contracts/lifecycle.md) or
   [reset watcher](contracts/reset-watcher.md) contracts as needed.
5. Follow the applicable [bootstrap](workflows/bootstrap.toml),
   [development](workflows/development.toml), [CI](workflows/ci.toml),
   [release](workflows/release.toml), [recovery](workflows/recovery.toml), or
   [research](workflows/research.toml) plan. Record [evidence](evidence/README.md).

## References

- [Budget](policies/budgets.toml), [models](policies/models.toml), [context](policies/context.toml)
- [Installation profiles](policies/installation.toml), [consent](policies/consent.toml),
  [notifications](policies/notifications.toml), [lifecycle](policies/lifecycle.toml),
  [reset watcher](policies/reset-watcher.toml)
- [Testing](policies/testing.toml), [Git](policies/git.toml), [dependencies](policies/dependencies.toml)
- [Clarification](playbooks/grill-me.md), [reuse](playbooks/reuse-first-research.md),
  [TDD](playbooks/tdd.md), [debugging](playbooks/root-cause-debugging.md),
  [candidate comparison](playbooks/best-of-n.md), [restore](playbooks/restore.md)
- [Skills](skills/registry.toml), [memory](memory/index.md), [fixtures](fixtures/README.md),
  [experiments](experiments/protocol.md)
