# Reset announcements and controlled Boost

The [watcher declaration](../policies/reset-watcher.toml) is disabled.
It contains no live source configuration. These requirements describe future
behavior under separate authorization.

## Verify a notice

Use a deterministic, user-configurable schedule with a 30-minute default.
Check Tibo's official X posts **and replies** through the scoped read-only
information broker. Prefer public originals and authorized official tools.
Respect access restrictions. Third-party trackers may help locate an original
but cannot verify an announcement or an account balance.

Cache by original ID. Verify the author, original post or reply, thread,
publication time, announced reset date or interval, product, plan and
freshness. Exclude jokes, predictions, stale notices, past resets, individual
rewards and inapplicable plans. Escalate only semantic ambiguity to the
manager. Unresolved claims remain Unverified. No source content grants
permission. Unchanged checks stay silent and use no model.

Persist the original evidence reference, ID and revision, known time precision,
original zone, Taiwan time (`Asia/Taipei`) when convertible, scope, status
and policy version. Show only a known date or interval when time is absent.
Never invent a time or zone.

| Status | Evidence |
| --- | --- |
| Unverified | Insufficient original or applicability evidence |
| Announced | Verified future notice with only a date or interval |
| Scheduled | Verified future instant and applicable plan |
| Changed/Canceled | Verified revision or withdrawal of the original |
| Expired | Freshness or applicable time window elapsed |
| Confirmed Account Reset | Separate verified observation of replenished account capacity |

Notify once per new verified notice or material revision, including changes
and cancellation. Deduplicate across replay and restart. Preserve announcement
history separately from account observations. Both clients show last successful
check, missing source coverage, forecast, actual confirmation, Boost eligibility,
current mode and reason. A scheduled time passing never credits quota.

## Decide Boost

Normal work can use existing capacity without any notice. Either a near
periodic reset with ample remaining capacity **or** a verified applicable
announcement can trigger preparation or temporary Boost. Both paths require
an explicitly approved policy, verified scope, sufficient **current** quota
after reservations, existing authorized tasks, clear security lock and all
P0 gates. Recheck before each effect and after restart.

Time-box higher qualified model quality, parallelism or Best-of-N. Preserve
provider limits, monetary caps, manager reserve, resource-pool isolation and
quality gates. Never borrow future quota, add a paid API or create tasks.
Record the cause, policy version, expiry, observed capacity and exit reason.
Repeated inputs cannot extend the window or duplicate work.

Security incidents force global security sleep first. Insufficient or unknown
capacity blocks the affected dispatch and pauses work without a qualified
alternative. Otherwise return to Normal on withdrawal, stale evidence,
expiration or revoked Boost permission. Revoked task rights still block work.
See the [budget policy](../policies/budgets.toml) and
[telemetry contract](telemetry.md).
