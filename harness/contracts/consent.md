# Consent and capabilities

**Freedom has a cost.** Show which data will move, to whom, for what
purpose, and what the action can change. The authenticated user must make
a separate affirmative choice for each new risk. Reject bundled or prechecked
choices. Silence, installation, service login, dismissing a notification,
consent for another purpose and provider replies confer no authority.

## Permission and Consent Center

The web client and CLI must show the same scoped record at the same cursor.
Show Allowed, Denied, Pending, Expired and Revoked decisions, including the
grantor, agent or plugin, operation, scope, purpose, data types, external
destination, risk and impact, expiration, source policy, consent revision,
usage history and last action. Include denied requests and pending changes.
Let the user inspect, modify or revoke each item at any time. Require fresh
opt-in before expanding access, including after settings changes or updates.

Keep declarative settings in TOML. Record authenticated decisions and their
versions in an independent audit ledger. Validate and snapshot changes before
applying them. A configuration import cannot supply consent.

## Every operation

1. The role broker authenticates the agent, run and assigned role. Determine
   risk from the actual effect and resolved target, including indirect effects.
   A command name, asserted role or manager request cannot establish authority.
2. Intersect user grants, workspace, project, task, provider, model and worker
   capabilities with scope, lease, data classification, budget, operation and
   target. A child can only narrow its parent's authority. Deny unknowns.
3. Immediately before each effect, recheck this intersection and the current
   generation. Atomically record intent, operation ID, consent and policy
   versions, lease generation and any single-use consumption. Serialize this
   decision against revocation. Apply the [notification rules](events.md).
4. Issue short-lived, least-privilege, nondelegable capabilities. Combine
   single use, time window, task completion or cancellation, project,
   resource, operation and purpose restrictions. Stop at the first limit.
   An outer authorization window can bound multiple shorter leases.
5. On revocation, advance the generation and deny old leases immediately.
   Fence in-flight work and [verify its outcome](lifecycle.md). Stop and
   report unauthorized high-risk operations.

## Optional credentials

The Vault and its credential operations start **Disabled**. Keep the interface
Disabled when absent or unverified. Mandatory authorization and isolation
remain in force in every profile. Ordinary provider login needs separate
explicit approval and grants no Vault access.

For a future verified implementation, prefer the local OS credential store
and support nonexportable hardware keys. Only an independent broker may sign
or authenticate under a purpose-specific lease. Return only the operation
result. No agent, including a manager, may read passwords, private keys or
raw credentials. Keep secrets out of TOML, context, handoffs, logs, audit
records and exports. Use synthetic canaries for the offline contract tests.

See the [consent policy](../policies/consent.toml) and
[permission boundaries](../policies/permissions.toml).
