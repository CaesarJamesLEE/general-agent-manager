# P0 quality and security plan

Revision 2027-01-02.1. Applies before and during the first line of product
code. Security and testing are acceptance and implementation prerequisites,
not late-stage work. A script, model, plugin, or Manager cannot waive them.

## Risk and test matrix
Maintain an independent Requirement / Risk / Test record containing requirement
ID, trust boundary, threat and severity, test level and technique, fixture
or environment, expected outcome, evidence, candidate and test revision,
status and residual risk. Every applicable mandatory criterion needs a
test or reviewed verifiable argument. Test all applicable security boundaries.
Mark unavailable/unknown explicitly; do not count unrun tests as success.

Test levels: unit, component integration, system integration, system,
end-to-end, acceptance, regression. Test types: functional and nonfunctional
(performance, resource budgets, stability, concurrency, accessibility,
compatibility, install/upgrade/rollback, migration, recovery). Techniques:
black-box, white-box, gray-box, equivalence partitions, boundaries, decision
tables, state transitions, pairwise/combinatorial, property-based, fuzzing,
differential, metamorphic, mutation, exploratory, model checking where
suitable. Use risk to select depth, not to waive required coverage.

Use independent deterministic oracles when possible. Behavioral evaluation
checks actual tool use, verified actions, authority, and evidence, not
just prose. Validate the tests using known positive/negative cases and
representative mutations; report coverage and escaped mutations separately.
No numerical metric proves absence of defects. A model judge complements,
never replaces, deterministic security and acceptance gates. Preserve
holdouts and prevent candidate writers from modifying the rubric or
protected cases. Record real failures for future regression; do not enable
automatic harness optimization during Phase 0.

## Security controls and verification
- Identity, scoped authorization, lease fencing, replay, revocation,
  privilege separation, credential brokers and no cross-workspace leakage.
- Sandbox boundaries: non-root, minimum capabilities, scoped mounts,
  resource limits, no host sockets, deny-by-default egress. Test attempts
  against synthetic protected resources; no live third-party attack tests.
- API and UI: input validation, authentication/authorization on every
  operation, CSRF/XSS/injection defenses where applicable, rate limits.
- Agent-specific risks: untrusted prompts/outputs, tool arguments, memory,
  retrieved content and plugin artifacts cannot grant authority. Test
  malicious synthetic inputs and deny unsafe output/actions.
- Supply chain: pin versions and hashes, review dependencies, provenance,
  vulnerability/secret scans, SBOM where applicable. Verify artifacts
  before promotion and isolate untrusted CI from release credentials.
- Data isolation: classification, redacted logs, separate cache and evidence,
  no secret exports, signed or integrity-checked artifacts where applicable.
- Recovery: verified backup/restore, revocation and audit, failure fencing,
  atomic budget reservations, checkpoint/resume and denial on unknown state.

## Network and information
Use a typed broker with authorization per request; never expose a freeform
proxy. Separate information, dependency, Git/CI and inference capabilities.
Validate data classification before sending a query, destination and redirect
policy, media type, maximum response, deadlines and request rates; block
protected destinations by default. Downloads are inert data. Use deterministic
parsing, redaction and extraction rather than executable pages when possible.
A cache hit or miss never grants new authority. Store reviewed entries with
source, hash, versions and freshness; separate public verified cache from
workspace-private data. Deny worker writes to shared cache and unauthorized
communication through it. Search/summary is optional, not a direct egress
fallback. No perfect sanitization is assumed. Full retrieval optimization
is deferred; enforce the closed boundary from the start.

## Admission, execution and release
Before any feature or bug-fix: establish the threat model and independent
acceptance with reproducible negative cases, then implement the smallest
isolated change with controls. Locally run fast targeted checks; before
merge run all applicable mandatory acceptance, regression and security
checks against the exact immutable candidate. Schedule intensive fuzzing,
mutation, fault/load and broad scans and run the applicable deep suites
before release or critical boundary changes. Reproduce on a clean approved
environment. Protect CI workflows and acceptance from candidate changes.
No high-severity or otherwise material unresolved security finding may
pass promotion; distinguish confirmed, suspected and false positives with
independent evidence. On failure preserve evidence, stop promotion and
restore safely; do not weaken guards. Use deterministic CLI and CI outputs,
deduplicated error fingerprints and minimal evidence references; call a
model only for complex analysis or new tests. Keep retry, time, cost and
no-progress bounds. Never trade coverage or security for tokens.

## Independent coverage for the freeze

Use the [decision crosswalk](decisions/0005-v00-freeze.md) and the negative
input in each supplemental row. Pair each denial with a permitted control.
Record severity, trust boundary, expected effect, test level, owner and
residual risk before code. Keep the driver and its audit observations outside
the sandbox. Check both brokers and the controller independently of Docker.

Use fixed seeds, virtual clocks, fake workers and providers, and isolated
processes to probe races, faults, duplicate deliveries and every dispatch
window. Include clock boundaries, notification loss, settings rollback,
storage failure and persistent security sleep. Test actual tool behavior
and ordering. Reserve independent model judgment for semantic questions
with reasons and evidence. Keep a fixed rubric and holdouts. A finite
safety or liveness model checks only the modeled cases. Preserve failures
as regression cases with minimal reproductions, retry bounds and backoff.

## Reference frameworks
- [ISTQB CTFL](https://istqb.org/wp-content/uploads/2024/11/ISTQB_CTFL_Syllabus_v4.0.1.pdf)
- [OWASP ASVS](https://asvs.owasp.org/)
- [OWASP WSTG](https://owasp.org/www-project-web-security-testing-guide/)
- [OWASP LLM Top 10](https://genai.owasp.org/llm-top-10/)
- [MITRE ATLAS](https://atlas.mitre.org/)
- [NIST SSDF](https://csrc.nist.gov/projects/ssdf)
- [GitHub Actions secure use](https://docs.github.com/en/actions/reference/security/secure-use)

## Runtime safety sequencing
Before first real dispatch, require offline evidence of admission, hard
budget reservation, trusted control/test boundary, safe transactional
dispatch, and independent stop/revocation. Test crash points between intent,
local commit, external action and receipt, including repeated delivery.
Run virtual-clock tests and fake provider scenarios first. Keep protected
test drivers and release authority outside untrusted execution. A candidate
may propose changes to GAM but cannot change the running trusted installation
or approve its own update. The watchdog and scoped brokers can revoke,
fence and stop without an LLM. See
[decision 0004](decisions/0004-runtime-safety.md).
