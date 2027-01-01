"""Public synthetic quota policy/freshness tests; no real provider authority."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, DAY_NS, Ledger, LedgerRejected, OfflineCheckpointBinding,
                        OfflineQuotaObservation, OfflineQuotaPolicy, OfflineQuotaRequest,
                        ReservationBound, WindowLimit)
from test_ledger import admission, intent
from test_ledger_b1b import measurement, terminal


NOW = DAY_NS + 100
CLOCK = ClockSample("boot", NOW, 100)


def window(name, cap, *, unit="tokens", start=DAY_NS, end=2 * DAY_NS, spent=0, worker_spent=0, pool="pool"):
    return WindowLimit(name, pool, unit, cap, spent, worker_spent, (cap + 3) // 4, start, end)


def observation(w, kind, *, limit=None, epoch="epoch", start_observed=DAY_NS, observed_boot=0,
                expiry=2 * DAY_NS, expiry_boot=1000, basis=None):
    return OfflineQuotaObservation("obs-" + w.window_id, w.window_id, limit or w.window_id, w.pool_id,
                                   "provider", "model", kind, w.unit, "source", "measured", w.cap, w.spent,
                                   w.worker_spent, "boot", start_observed, observed_boot, expiry, expiry_boot,
                                   w.start_utc_ns, w.end_utc_ns, epoch, basis)


def base(*, all_kinds=False, weekly_cap=71, daily_spent=0, daily_worker_spent=0):
    daily = window("daily", weekly_cap // 7, spent=daily_spent, worker_spent=daily_worker_spent)
    weekly = window("weekly", weekly_cap, start=0, end=7 * DAY_NS)
    ws = (daily, weekly)
    obs = (observation(daily, "daily", basis="weekly"), observation(weekly, "weekly", start_observed=0))
    if all_kinds:
        five = window("five", 20, end=DAY_NS + 5 * 3600 * 10**9)
        money = window("money", 100, unit="microdollars")
        specific = window("specific", 4, unit="count")
        ws += (five, money, specific)
        obs += (observation(five, "five-hour"), observation(money, "money"), observation(specific, "provider-specific"))
    policy = OfflineQuotaPolicy("policy", "pool", "provider", "model", "policy-1", "limited", "UTC",
                                tuple(w.window_id for w in ws), False, "source")
    return ws, obs, policy


def request(ws, *, name="request", role="coder", amount=0, paid=False):
    i = replace(intent(name, role=role), bounds=tuple(ReservationBound(w.window_id, amount) for w in ws))
    return OfflineQuotaRequest(name, "policy", i, "provider", "model", paid)


class QuotaTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)

    def seed(self, ws, obs, policy, *requests, clock=CLOCK, locked=False, admissions=(), receipts=(), settlements=()):
        self.ledger._seed_offline_fixture(clock=clock, windows=tuple(ws), admissions=tuple(admissions),
                                          receipts=tuple(receipts), settlements=tuple(settlements), locked=locked,
                                          quota_policies=(policy,), quota_observations=tuple(obs), quota_requests=tuple(requests))

    def evaluate(self, q, status, warnings=()):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        self.assertEqual(self.ledger.evaluate_offline_quota(q), {"status": status, "request_id": q.request_id,
                                                                "warning_window_ids": list(warnings), "dispatch_allowed": False})
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_all_required_kinds_and_floor_ceil(self):
        ws, obs, policy = base(all_kinds=True)
        q = request(ws, amount=1)
        self.seed(ws, obs, policy, q)
        self.evaluate(q, "eligible")
        self.evaluate(replace(q, request_id="not-seeded"), "denied")
        self.evaluate(replace(q, provider_id="different"), "denied")
        snap = self.ledger.snapshot()
        self.assertTrue(all(o["freshness"] == "fresh" for o in snap["quota_observations"]))
        self.assertEqual(set(snap["quota_requests"][0]), {"request_id", "digest"})
        self.assertEqual(snap["operations"], [])

    def test_worker_manager_and_warning_boundary(self):
        ws, obs, policy = base(weekly_cap=70, daily_spent=1, daily_worker_spent=1)
        # Daily cap=10, worker cap=7. Worker projected 6 warns; manager only
        # warns at total projected 8. Both are exact integer comparisons.
        worker = request(ws, name="worker", amount=5)
        too_much = request(ws, name="too-much", amount=7)
        manager = request(ws, name="manager", role="project-manager", amount=7)
        paid = request(ws, name="paid", paid=True)
        assistant = request(ws, name="assistant", role="assistant")
        self.seed(ws, obs, policy, worker, too_much, manager, paid, assistant)
        self.evaluate(worker, "eligible", ("daily",))
        self.evaluate(too_much, "denied")
        self.evaluate(manager, "eligible", ("daily",))
        self.evaluate(paid, "denied")
        self.evaluate(assistant, "denied")

    def test_zero_cap_and_zero_worker_capacity(self):
        ws, obs, policy = base(weekly_cap=0)
        q = request(ws)
        self.seed(ws, obs, policy, q)
        self.evaluate(q, "eligible")

    def test_unknown_and_estimated_freshness(self):
        ws, obs, policy = base(all_kinds=True)
        q = request(ws)
        obs = (replace(obs[0], quality="unknown", cap=None), obs[1], replace(obs[2], quality="estimated"), *obs[3:])
        self.seed(ws, obs, policy, q)
        self.evaluate(q, "denied")
        freshness = {o["window_id"]: o["freshness"] for o in self.ledger.snapshot()["quota_observations"]}
        self.assertEqual(freshness["daily"], "unknown")
        self.assertEqual(freshness["five"], "stale")

    def test_strict_both_expiries_and_clock_latch(self):
        ws, obs, policy = base()
        q = request(ws)
        self.seed(ws, obs, policy, q)
        self.evaluate(q, "eligible")
        self.ledger._observe_offline_clock(ClockSample("boot", NOW + 1, 1000))
        self.evaluate(q, "denied")
        self.ledger._observe_offline_clock(ClockSample("boot", 1, 1001))
        self.evaluate(q, "denied")

    def test_native_reset_does_not_refresh_daily_and_basis_can_expire(self):
        daily = window("daily", 10, spent=7, worker_spent=7)
        old = window("weekly-old", 70, start=0, end=DAY_NS + 200)
        new = window("weekly-new", 700, start=DAY_NS + 200, end=8 * DAY_NS)
        old_five = window("five-old", 10, end=DAY_NS + 200)
        new_five = window("five-new", 20, start=DAY_NS + 200)
        ws = (daily, old, new, old_five, new_five)
        obs = (observation(daily, "daily", basis="weekly-old"),
               observation(old, "weekly", limit="weekly", start_observed=0, expiry=DAY_NS + 200, expiry_boot=200),
               observation(new, "weekly", limit="weekly", epoch="second", start_observed=DAY_NS + 250, observed_boot=250),
               observation(old_five, "five-hour", limit="five", expiry=DAY_NS + 200, expiry_boot=200),
               observation(new_five, "five-hour", limit="five", epoch="second", start_observed=DAY_NS + 250, observed_boot=250))
        policy = OfflineQuotaPolicy("policy", "pool", "provider", "model", "policy-1", "limited", "UTC", ("daily", "weekly", "five"), False, "source")
        first = request((daily, old, old_five), name="first")
        later = request((daily, new, new_five), name="later")
        too_much = request((daily, new, new_five), name="excess", amount=1)
        self.seed(ws, obs, policy, first, later, too_much)
        self.evaluate(first, "eligible", ("daily",))
        self.ledger._observe_offline_clock(ClockSample("boot", DAY_NS + 200, 200))
        self.evaluate(later, "denied")
        self.ledger._observe_offline_clock(ClockSample("boot", DAY_NS + 250, 250))
        self.evaluate(later, "eligible", ("daily",))
        self.evaluate(too_much, "denied")

    def test_future_native_window_requires_in_period_observation(self):
        ws, obs, policy = base()
        future = window("future-five", 20, start=DAY_NS + 200)
        policy = replace(policy, required_limits=policy.required_limits + ("future-five",))
        ws += (future,)
        q = request(ws)
        # Same future window and later clock. Only the actual measurement's
        # time changes; an earlier measurement must not attest a reset.
        for measured_time, measured_boot, expected in ((NOW, 100, "denied"), (DAY_NS + 200, 200, "eligible")):
            with self.subTest(expected=expected):
                workspace = self.workspace / expected
                workspace.mkdir(mode=0o700)
                self.db = workspace / "state" / "ledger.db"
                self.ledger = Ledger(workspace, self.db, initialize=True)
                future_observation = observation(future, "five-hour", start_observed=measured_time, observed_boot=measured_boot)
                self.seed(ws, (*obs, future_observation), policy, q)
                self.evaluate(q, "denied")
                self.ledger._observe_offline_clock(ClockSample("boot", DAY_NS + 200, 200))
                self.evaluate(q, expected)

    def test_source_basis_and_reserve_mismatches(self):
        ws, obs, policy = base()
        q = request(ws)
        self.seed(ws, (replace(obs[0], source_id="other"), obs[1]), policy, q)
        self.evaluate(q, "denied")

    def test_held_then_actual_accounting(self):
        ws, obs, policy = base()
        q = request(ws, amount=5)
        a = replace(intent("a", amount=3), bounds=tuple(ReservationBound(w.window_id, 3) for w in ws))
        r = replace(terminal(a, "result"), observed_utc_ns=NOW, observed_boottime_ns=100)
        s = measurement(a, r, "actual", (1, 1))
        self.seed(ws, obs, policy, q, admissions=(admission(a, expires_utc_ns=2 * DAY_NS, expires_boottime_ns=1000),), receipts=(r,), settlements=(s,))
        self.ledger.prepare(a, "grant-a")
        self.evaluate(q, "denied")
        self.ledger.claim_offline("a", "claim")
        self.ledger.record_offline_receipt(r)
        self.ledger.settle_offline(s)
        self.evaluate(q, "eligible", ("daily",))

    def test_malformed_seed_and_persisted_digest_rejected(self):
        ws, obs, policy = base()
        q = request(ws)
        before = self.db.read_bytes()
        for malformed in (replace(policy, mode="unlimited"), replace(policy, timezone="local"), replace(policy, allow_extra_paid_api=True)):
            with self.assertRaises(LedgerRejected):
                self.seed(ws, obs, malformed, q)
            self.assertEqual(before, self.db.read_bytes())
        self.seed(ws, obs, policy, q)
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE quota_requests SET digest='bad'")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.evaluate_offline_quota(q)
        self.assertEqual(raw, self.db.read_bytes())

    def test_checkpoint_quota_state_and_v4_preopen_denial(self):
        ws, obs, policy = base()
        q = request(ws)
        self.seed(ws, obs, policy, q)
        checkpoints = self.workspace / "checkpoints"
        checkpoints.mkdir(mode=0o700)
        path = checkpoints / "backup.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["status"], "verified")
        self.ledger._observe_offline_clock(ClockSample("boot", NOW + 1, 101))
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["live-state-diverged"])
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("PRAGMA user_version=4")
        raw = self.db.read_bytes()
        with patch("gam.ledger.sqlite3.connect", side_effect=AssertionError("old version opened")):
            with self.assertRaises(LedgerRejected):
                Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
