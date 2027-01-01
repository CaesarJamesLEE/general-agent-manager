# Telemetry and budget contract

Collect structured provider and runtime events, Git observations, and actual
CI results. Prefer streams, then scoped polling, then labeled historical
backfill. Validate, redact, normalize, and deduplicate before projecting a
snapshot. A model cannot write the usage ledger directly. Show source, units,
observation time, freshness, and measured, estimated, or unknown quality.
Bind each observation to authenticated identity, source, session, run,
sequence, counter epoch and time. A historical backfill cannot attest live
quota. Keep raw sensitive prompts and secrets out of telemetry. Default to
30 days of configurable usage history. Retain protected authorization, audit,
active work and recovery evidence for as long as required for integrity.

## Model facts and task context

Key the [registry](../policies/context.toml) by provider, model and version.
Both clients must show the official minimum and maximum context window,
default, maximum output, actual occupancy, current context budget, output
limit and thinking level. Include the source and last verification time.
Mark each missing or unverified fact **Unknown**. Never infer limits from a
name or give unbounded capacity when a trusted upper bound is missing.

Allow user adjustments within verified bounds and supported settings.
Reject incompatible settings or unbounded dispatch. Search local indexes,
CLI results and scoped memory first. Deduplicate excerpts, reference large
artifacts and compress only when needed. Preserve requirements, permissions,
acceptance, versions and failure evidence. Rebuild the smallest sufficient
context per task after a switch or interruption. Keep unrelated transcripts
and credentials out.

## Counters and progress

Separate input, cached input, output, and reasoning tokens. Avoid counting
overlapping categories twice. Difference cumulative counters only within
the same source, session, run, and counter epoch. Establish a new baseline
after a reset or fork. Keep context occupancy, subscription quota, actual
charges, and estimates separate. Missing fields remain unknown.

Use accepted gate weight divided by total applicable weight for the current
revision. Retain prior denominators. Estimate a range from the critical path,
observed durations, queue, resources, and known resets. Report insufficient
data when history is sparse. Both clients read the same confirmed event cursor.

## Reservations and windows

Apply the intersection of authorization, workspace, project, role, provider,
model, rate, daily, five-hour, weekly, and monetary limits. Isolate resource
pools, credentials and data permissions. Never transfer charges or quota
between them. In Normal mode the default daily cap for every role is 1/7 of
weekly quota in the configured calendar time zone. A short reset never
refreshes the daily cap. Prioritize planning,
then useful critical work with expiring capacity. Keep the manager reserve
inside the cap. Switch workers near that boundary only to qualified alternatives.

Before dispatch, atomically reserve a credible upper bound across all applicable
limits, including in-flight work. Deny unbounded requests. Carry open reservations
and window IDs across resets and restarts. Reconcile against actual reports,
including outside consumption, cancellation, and delayed responses. Unknown
use must never become zero by default. If no eligible fallback remains, pause,
save a checkpoint, and notify the user of the affected scope, limit, available
evidence, and next verified reset. Never purchase more capacity automatically.

Limited is the default. Custom limits require user configuration, including
time zone, daily share and monetary caps. Unlimited disables only explicitly
selected limits. Keep monitoring, native restrictions, and remaining policies.
Reset Boost needs prior authorization and verified available capacity. Record
the trigger, policy version, confirmation time, expiry, and reversion reason.
Never anticipate a reset or increase an API cap. Follow the
[watcher and Boost rules](reset-watcher.md) for the independent triggers,
freshness, safety priority and return to Normal. See the
[budget policy](../policies/budgets.toml).
