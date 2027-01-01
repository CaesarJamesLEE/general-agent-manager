# Decision 0003. Quality, security, and authorization are P0
Accepted direction, revision 2027-01-01.3. These requirements supersede
any suggestion to postpone security or testing until after feature code.

- Testability, threat modeling, authorization and least privilege come
  before implementation. Controls and tests ship with each capability.
- Enforce scope and permissions in deterministic Core/Broker code; do not
  trust prompts, model decisions, external content, or sandbox isolation
  alone. A missing control disables its corresponding capability.
- Independent acceptance and a separate review of test oracles are required.
  Directly check behavior and outcomes. Fix the evaluator rather than
  reward-hack it; preserve versions and historical results.
- Keep all test coverage dimensions and residual risks visible. Automated
  proof of no defects is not claimed. Failed, missing, skipped, flaky or
  unknown mandatory evidence blocks promotion. Material unresolved security
  findings block release. Risk-based deep tests do not remove mandatory
  regression or security tests.
- Deterministic tools and concise reproducible evidence reduce model calls.
  No time, cost or quota optimization changes the P0 gates.
- Networking is deny-by-default with typed scoped brokers. Cache-first
  research is a planned extension, not a generic proxy or authority grant.
- V00-38 through V00-42 add independent acceptance of these requirements.
  The [quality and security plan](../quality-security.md) describes coverage.
  All product acceptance statuses remain not_run. No implementation, actual
  network grant, service activation or external-security testing is authorized.
