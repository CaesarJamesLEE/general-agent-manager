"""Synthetic broker claim revalidation, never a real worker launch."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, DAY_NS, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        OfflineCheckpointBinding, ReservationBound)
from test_ledger import admission, intent
from test_ledger_b1b import measurement, terminal
from test_ledger_wp2b import base, observation, window, CLOCK, NOW
from test_ledger_wp2c1 import broker_facts


class BrokerClaimTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)
        self.ws, self.obs, self.policy = base()

    def seed(self, *groups, extra_requests=(), extra_quota=(), admissions=(), receipts=(), settlements=()):
        self.ledger._seed_offline_fixture(clock=CLOCK, windows=self.ws, admissions=tuple(admissions),
                                          principals=tuple(g[0] for g in groups), decisions=tuple(g[1] for g in groups),
                                          capabilities=tuple(g[2] for g in groups), revocations=tuple(g[3] for g in groups),
                                          quota_policies=(self.policy,), quota_observations=self.obs,
                                          quota_requests=tuple(g[4].quota_request for g in groups) + extra_quota,
                                          broker_requests=tuple(g[4] for g in groups) + extra_requests,
                                          receipts=tuple(receipts), settlements=tuple(settlements))

    def denied(self, callback, exception=LedgerRejected):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exception):
            callback()
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_cap_boundary_existing_hold_and_historical_prepare(self):
        group = broker_facts(self.ws, amount=7)
        req = group[4]
        self.seed(group)
        original = self.ledger.prepare_broker_offline(req)
        before = self.ledger.snapshot()
        self.denied(lambda: self.ledger.claim_offline(original["operation_id"], "claim"))
        claim = self.ledger.claim_broker_offline(req, "claim")
        self.assertEqual(claim["status"], "claimed")
        self.assertEqual(claim["warning_window_ids"], ["daily"])
        self.assertFalse(claim["dispatch_allowed"])
        snap = self.ledger.snapshot()
        self.assertEqual(before["reservations"], snap["reservations"])
        self.assertEqual(before["broker_decisions"], snap["broker_decisions"])
        self.assertEqual(snap["operations"][0]["status"], "claimed")
        self.assertEqual(len(snap["claims"]), 1)
        evidence = snap["broker_claim_decisions"][0]["evidence"]
        self.assertEqual(evidence["own_reservation_ids"], original["reservation_ids"])
        self.assertTrue(evidence["includes_own_hold"])
        self.assertEqual(evidence["windows"][0]["own_held_amount"], 7)
        self.assertEqual(evidence["windows"][0]["reserved_total"], 7)
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.prepare_broker_offline(req), {**original, "status": "duplicate"})
        self.assertEqual(self.ledger.claim_broker_offline(req, "claim"), {**claim, "status": "duplicate"})
        self.assertEqual(raw, self.db.read_bytes())

    def test_revocation_then_sticky_denied_claim(self):
        group = broker_facts(self.ws)
        req = group[4]
        self.seed(group)
        self.ledger.prepare_broker_offline(req)
        before = self.ledger.snapshot()["reservations"]
        self.ledger.revoke_offline(group[3])
        denied = self.ledger.claim_broker_offline(req, "claim")
        self.assertEqual(denied["reason"], "consent-denied")
        self.assertIsNone(denied["audit_id"])
        self.assertEqual(self.ledger.snapshot()["claims"], [])
        self.assertEqual(self.ledger.snapshot()["reservations"], before)
        self.assertEqual(self.ledger.snapshot()["broker_claim_outbox"][0]["event"]["event_type"], "broker.claim-denied")
        self.ledger._observe_offline_clock(ClockSample("boot", 2 * DAY_NS, 1000))
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.claim_broker_offline(req, "claim"), {**denied, "status": "duplicate"})
        self.denied(lambda: self.ledger.claim_broker_offline(req, "other"), LedgerConflict)

    def test_native_rollover_denies_despite_consent_ttl(self):
        short = window("short", 20, end=NOW + 50)
        self.ws += (short,)
        self.obs += (observation(short, "five-hour"),)
        self.policy = replace(self.policy, required_limits=self.policy.required_limits + ("short",))
        group = broker_facts(self.ws)
        req = group[4]
        self.seed(group)
        self.ledger.prepare_broker_offline(req)
        self.ledger._observe_offline_clock(ClockSample("boot", NOW + 50, 150))
        result = self.ledger.claim_broker_offline(req, "claim")
        self.assertEqual(result["reason"], "quota-denied")
        self.assertEqual(self.ledger.snapshot()["broker_claim_outbox"][0]["event"]["event_type"], "broker.pause-required")
        self.assertTrue(all(r["reservation_status"] == "held" for r in self.ledger.snapshot()["reservations"]))

    def test_clock_latch_and_generic_precedence(self):
        group = broker_facts(self.ws)
        req = group[4]
        self.seed(group)
        raw = self.db.read_bytes()
        before_prepare = self.ledger.claim_broker_offline(req, "claim")
        self.assertIsNone(before_prepare["reason"])
        self.assertEqual(raw, self.db.read_bytes())
        self.ledger.prepare_broker_offline(req)
        self.ledger._observe_offline_clock(ClockSample("boot", NOW - 1, 101))
        result = self.ledger.claim_broker_offline(req, "claim")
        self.assertEqual(result["reason"], "consent-denied")
        raw = self.db.read_bytes()
        generic = self.ledger.claim_broker_offline(replace(req, broker_request_id="unknown"), "claim")
        self.assertIsNone(generic["broker_audit_id"])
        self.assertIsNone(generic["reason"])
        self.assertEqual(raw, self.db.read_bytes())

    def test_claim_id_collision_with_legacy_and_other_broker(self):
        group = broker_facts(self.ws)
        other = broker_facts(self.ws, name="b")
        req = group[4]
        legacy = replace(intent("legacy"), bounds=tuple(ReservationBound(w.window_id, 1) for w in self.ws))
        grant = admission(legacy, expires_utc_ns=2 * DAY_NS, expires_boottime_ns=1000)
        self.seed(group, other, admissions=(grant,))
        self.ledger.prepare(legacy, grant.admission_id)
        self.ledger.claim_offline(legacy.operation_id, "legacy-claim")
        self.ledger.prepare_broker_offline(req)
        self.ledger.prepare_broker_offline(other[4])
        self.denied(lambda: self.ledger.claim_broker_offline(req, "legacy-claim"), LedgerConflict)
        self.ledger.claim_broker_offline(req, "claim")
        self.denied(lambda: self.ledger.claim_broker_offline(other[4], "claim"), LedgerConflict)
        self.denied(lambda: self.ledger.claim_broker_offline(req, "different"), LedgerConflict)

    def test_settlement_after_claim_revoke_and_replay(self):
        group = broker_facts(self.ws)
        req = group[4]
        i = req.consent_request.intent
        r = replace(terminal(i, "result"), observed_utc_ns=NOW, observed_boottime_ns=100)
        s = measurement(i, r, "actual", (1, 0))
        self.seed(group, receipts=(r,), settlements=(s,))
        original = self.ledger.prepare_broker_offline(req)
        claimed = self.ledger.claim_broker_offline(req, "claim")
        self.ledger.revoke_offline(group[3])
        self.ledger.record_offline_receipt(r)
        self.ledger.settle_offline(s)
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.claim_broker_offline(req, "claim"), {**claimed, "status": "duplicate"})
        self.assertEqual(self.ledger.prepare_broker_offline(req), {**original, "status": "duplicate"})
        directory = self.workspace / "checkpoints"
        directory.mkdir(mode=0o700)
        path = directory / "backup.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["status"], "verified")

    def test_atomic_failure_after_wp1_claim_and_postcommit_loss(self):
        group = broker_facts(self.ws)
        req = group[4]
        self.seed(group)
        self.ledger.prepare_broker_offline(req)
        connect = sqlite3.connect
        class Failure(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO broker_claim_outbox"):
                    raise ValueError("synthetic failure")
                return super().execute(sql, parameters)

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Failure)):
            self.denied(lambda: self.ledger.claim_broker_offline(req, "claim"), LedgerStorageError)
        self.assertEqual(self.ledger.snapshot()["claims"], [])

        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.claim_broker_offline(req, "claim")
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.claim_broker_offline(req, "claim")["status"], "duplicate")
        self.assertEqual(len(self.ledger.snapshot()["claims"]), 1)

    def test_silent_omitted_denial_group_and_missing_claim_decision(self):
        group = broker_facts(self.ws)
        req = group[4]
        self.seed(group)
        self.ledger.prepare_broker_offline(req)
        self.ledger.revoke_offline(group[3])
        connect = sqlite3.connect
        class Omitted(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith(("INSERT INTO broker_claim_audit", "INSERT INTO broker_claim_outbox", "INSERT INTO broker_claim_decisions")):
                    return super().execute("SELECT 1")
                return super().execute(sql, parameters)

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Omitted)):
            self.denied(lambda: self.ledger.claim_broker_offline(req, "claim"), LedgerStorageError)
        self.assertEqual(self.ledger.claim_broker_offline(req, "claim")["reason"], "consent-denied")
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("DELETE FROM broker_claim_decisions")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.claim_broker_offline(req, "claim")
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
