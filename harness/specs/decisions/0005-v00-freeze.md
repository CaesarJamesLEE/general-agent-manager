# Decision 0005. Freeze the v0.0 contracts and acceptance scope

Revision 2027-01-02.1 adds mandatory cases to the requirements in
[0004](0004-runtime-safety.md). The [original matrix](../acceptance.csv)
and [gate register](../../gates/index.toml) retain revision 2027-01-01.4
and their original checksums. The [supplement](../acceptance-fd.csv)
assigns stable product IDs. Its `extends` column links each new case to
related original criteria. Both matrices apply in full. The FD labels
group decisions and do not add another set of verdicts.

| Decision | Product IDs | Boundary to verify |
| --- | --- | --- |
| FD-01 | V00-48–49 | [Selective installation and portable profiles](../../contracts/plugin.md) |
| FD-02 | V00-50–51 | [Informed user consent and visible data flows](../../contracts/consent.md) |
| FD-03 | V00-52–53 | [Per-effect authority and compound leases](../../policies/consent.toml) |
| FD-04 | V00-54–55 | [Disabled Vault and result-only broker](../../contracts/consent.md) |
| FD-05 | V00-56–57 | [Mandatory durable notifications](../../contracts/events.md) |
| FD-06 | V00-58 | [Immediate revocation and actual outcomes](../../contracts/lifecycle.md) |
| FD-07 | V00-59–60 | [Disconnect, termination and remote fencing](../../contracts/lifecycle.md) |
| FD-08 | V00-61–62 | [Owned pause teardown and event wake](../../policies/lifecycle.toml) |
| FD-09 | V00-63–64 | [Global security sleep and user-only recovery](../../roles/user.md) |
| FD-10 | V00-65–66 | [Trusted time and durable limits](../../contracts/checkpoint.md) |
| FD-11 | V00-67–68 | [Verified context facts and task reconstruction](../../contracts/telemetry.md) |
| FD-12 | V00-69–70 | [Evidence loss and safe restore](../../contracts/checkpoint.md) |
| FD-13 | V00-71–72 | [Typed broker and cache isolation](../../contracts/plugin.md) |
| FD-14 | V00-73–74 | [Live preflight after offline safety proof](../../contracts/task.md) |
| FD-15 | V00-75–76 | [Versioned upgrade and rollback](../../playbooks/restore.md) |
| FD-16 | V00-77–82 | [Verified notices, account resets and bounded Boost](../../contracts/reset-watcher.md) |

M2a and M2b are ordered parts of M2. Prove the safety controls offline
before live preflight. Test unreachable workers and credential operations
with isolated doubles. The full remote runtime, live Vault and external agent
adapters remain outside this bootstrap. Profile declarations grant no access.
All product and harness records remain `not_run`.
