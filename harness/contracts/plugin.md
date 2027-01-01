# Future plugin contract

These are design requirements. No plugin, broker, runner, or remote action is
implemented in the harness.

## Selective installation

All [profiles](../policies/installation.toml) retain the framework, protocols,
basic CLI and API, plugin loader and nonremovable P0 controls. Missing
implementations appear Unavailable. Keep unverified capabilities Disabled.

| Profile | Optional components |
| --- | --- |
| Core Only | None. Exclude all adapters, core and community plugins, harnesses, skills and GUI. |
| Default | Maintained web and CLI tools, recommended provider, Git and CI plugins, harness, skills and themes. Grant no access on install. |
| Custom | Select each plugin, adapter, harness, skill or interface individually. |

Store choices and resolved versions in a TOML manifest and lockfile. Support
switching, selective uninstall and export/import without secrets or grants.
For manual updates or user-configured tracking, review dependencies, version
compatibility, capabilities and risks. Validate settings, snapshot and test
changes in isolation. Require [new consent](consent.md) for added risk.
On failure restore the previous set, settings and data while preserving locks,
revocations, provenance and evidence. Never uninstall the safety boundary.

## Isolation and lifecycle

Record a unique ID, kind (core or community), version, API version, entry point,
source, license, integrity hash, and requested filesystem, network, and tool
capabilities. Review dependencies and compatibility before admission. Deny
undeclared capabilities. Both classes run as non-root in Docker with scoped
mounts, minimal capabilities, seccomp, resource limits and restricted
networking. Prefer a rootless engine. Keep host sockets and raw
credentials outside. A broker must recheck scope and operation for each
authorized host call. Container access alone grants no host authority.

Test new versions in isolation. Negative checks cover host reads and writes,
credential access, and cross-workspace queries. Restore the prior version and
state on failure.

## Replaceable CI/CD adapter

GitHub Actions is the first planned adapter. Require a scoped repository,
candidate commit, workflow revision, acceptance revision, and request ID.
Keep service credentials in the broker. Return a stable run reference and
typed outcomes. Redact logs before exposing them.

| Operation | Expected behavior |
| --- | --- |
| `run` | Start an approved workflow once per idempotency key and bind it to the candidate. |
| `status` | Return the actual commit, workflow, jobs, conclusion, and observation time. |
| `logs` | Read scoped, redacted output by run and job with a continuation cursor. |
| `artifacts` | List artifact references, hashes, and retention for this run. |
| `cancel` | Request cancellation and verify the final status before marking it stopped. |

Contract tests must reject a stale commit, mismatched revision, missing artifact,
unauthorized request, duplicate creation, or skipped required check. Pending,
unavailable, canceled, and unknown results block promotion. Recheck when the
target changes. Require independent review of the final candidate.

## Release record

The [promotion routes](../workflows/release.toml) describe a future process.
Track the previous promoted base, selected source commits, changed paths,
accepted dependencies, test and requirement revisions, resulting commit and
tree, CI and artifact references, version, immutable tag, and restore point.
Never squash unrelated integration work into a feature. Rebuild and retest
the selected tree before each promotion. Keep preview tags off `stable`.
Use a new corrective commit for recovery and preserve published tags.

The [bootstrap workflow](../../.github/workflows/ci.yml) runs untrusted PR
checks with read-only repository access and no deployment credentials.
It does not implement these adapter operations or publish releases.

## Typed network capability
Default deny general egress for worker and plugin sandboxes. Operations
must pass through separately scoped brokers for information reads,
dependency acquisition, Git/CI, or configured model inference. Reject
undeclared operations, arbitrary proxy requests, credential forwarding,
and access to protected addresses. The receiving service validates
destination, redirects, media type, rate, time and size bounds, and data
classification; it never executes retrieved content. Use reviewed,
immutable, scope-separated cache entries with source, integrity and
freshness. Treat extracted text and summaries as untrusted data.
Cache misses never relax permissions. An unavailable broker does not
authorize direct network access. Check verified public read-only data and
isolated workspace caches first. Validate version, source, hash and freshness.
Only the trusted service may populate shared storage. Keep writable outputs
private to the attempt. Apply the same controls to custom Lua and external
scripts. See
[quality and security plan](../specs/quality-security.md).

The trusted host test driver and release gate remain outside candidate
execution. The candidate cannot edit protected acceptance, evaluator,
CI credentials, or release keys. For high-risk scenarios expose only the
interface under test, not hidden expected answers or privileged test files.
Verify evidence from the trusted driver and matching immutable candidate.
A model transport is qualified separately from the tool execution sandbox;
a model connection is not a general egress authorization.
