"""Public typed synthetic broker prepare tests; never claim or dispatch."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import hashlib
import json
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, DAY_NS, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        OfflineBrokerRequest, OfflineCheckpointBinding, OfflineQuotaRequest, ReservationBound)
from test_ledger import admission, intent
from test_ledger_wp2a import facts
from test_ledger_wp2b import base, CLOCK, NOW


def broker_facts(ws, *, name="a", amount=1):
    p, d, cap, c, revoke = facts(name=name)
    i = replace(c.intent, bounds=tuple(ReservationBound(w.window_id, amount) for w in ws))
    d = replace(d, intent=i, expires_utc_ns=2 * DAY_NS, expires_boottime_ns=1000)
    cap = replace(cap, intent=i, expires_utc_ns=2 * DAY_NS, expires_boottime_ns=999)
    c = replace(c, intent=i)
    q = OfflineQuotaRequest("quota-" + name, "policy", i, "provider", "model", False)
    return p, d, cap, revoke, OfflineBrokerRequest("broker-" + name, c, q)


def generated(request):
    from dataclasses import asdict
    doc = json.dumps(asdict(request), sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(("gam-offline-broker-admission-v1:" + doc).encode()).hexdigest()


class BrokerTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)
        self.ws, self.obs, self.policy = base()
        self.group = broker_facts(self.ws)

    def seed(self, *groups, extra_requests=(), extra_quota=(), admissions=(), locked=False, observations=None):
        self.ledger._seed_offline_fixture(clock=CLOCK, windows=self.ws, admissions=tuple(admissions), locked=locked,
                                          principals=tuple(g[0] for g in groups), decisions=tuple(g[1] for g in groups),
                                          capabilities=tuple(g[2] for g in groups), revocations=tuple(g[3] for g in groups),
                                          quota_policies=(self.policy,), quota_observations=self.obs if observations is None else observations,
                                          quota_requests=tuple(g[4].quota_request for g in groups) + extra_quota,
                                          broker_requests=tuple(g[4] for g in groups) + extra_requests)

    def denied(self, callback, exc=LedgerRejected):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exc):
            callback()
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_prepare_and_replay_after_revoke(self):
        req = self.group[4]
        self.seed(self.group)
        self.denied(lambda: self.ledger.prepare(req.consent_request.intent, generated(req)))
        self.denied(lambda: self.ledger.claim_offline(req.consent_request.intent.operation_id, "claim"))
        result = self.ledger.prepare_broker_offline(req)
        self.assertEqual(result["status"], "prepared")
        self.assertEqual(result["admission_id"], generated(req))
        self.assertFalse(result["dispatch_allowed"])
        snap = self.ledger.snapshot()
        self.assertEqual(len(snap["operations"]), 1)
        self.assertEqual(len(snap["reservations"]), 2)
        self.assertEqual(len(snap["broker_decisions"]), 1)
        self.assertEqual(snap["broker_outbox"][0]["event"]["event_type"], "broker.prepared")
        self.assertEqual(snap["broker_outbox"][0]["event"]["result"], result)
        self.assertEqual(len(snap["broker_decisions"][0]["evidence"]["windows"]), 2)
        self.denied(lambda: self.ledger.claim_offline(result["operation_id"], "claim"))
        self.ledger.revoke_offline(self.group[3])
        self.ledger._observe_offline_clock(ClockSample("boot", 2 * DAY_NS, 1000))
        self.ledger = Ledger(self.workspace, self.db)
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.prepare_broker_offline(req), {**result, "status": "duplicate"})
        self.assertEqual(raw, self.db.read_bytes())

    def test_denied_paid_retry_and_conflict(self):
        req = self.group[4]
        paid_q = replace(req.quota_request, request_id="paid", requires_extra_paid_api=True)
        bad = replace(req, broker_request_id="paid-broker", quota_request=paid_q)
        competitor = replace(req, broker_request_id="competitor")
        self.seed(self.group, extra_requests=(bad, competitor), extra_quota=(paid_q,))
        denied = self.ledger.prepare_broker_offline(bad)
        self.assertEqual(denied["reason"], "quota-denied")
        self.assertIsNone(denied["admission_id"])
        self.assertEqual(denied["reservation_ids"], [])
        self.assertEqual(self.ledger.snapshot()["broker_outbox"][0]["event"]["event_type"], "broker.pause-required")
        self.assertEqual(self.ledger.snapshot()["operations"], [])
        self.assertEqual(self.ledger.prepare_broker_offline(bad), {**denied, "status": "duplicate"})
        self.assertEqual(self.ledger.prepare_broker_offline(req)["status"], "prepared")
        self.denied(lambda: self.ledger.prepare_broker_offline(competitor), LedgerConflict)

    def test_unseeded_and_mismatch_union_fence(self):
        req = self.group[4]
        other = replace(req.quota_request, request_id="other-quota", intent=replace(req.quota_request.intent, task_id="other-task", operation_id="other-op", run_id="other-run"))
        bad = replace(req, broker_request_id="mismatch", quota_request=other)
        self.seed(self.group, extra_requests=(bad,), extra_quota=(other,))
        self.denied(lambda: self.ledger.claim_offline("other-op", "claim"))
        self.denied(lambda: self.ledger.prepare(other.intent, "anything"))
        before = self.db.read_bytes()
        unknown = self.ledger.prepare_broker_offline(replace(req, broker_request_id="unknown"))
        self.assertEqual(unknown["status"], "denied")
        self.assertIsNone(unknown["broker_audit_id"])
        self.assertIsNone(unknown["reason"])
        self.assertEqual(before, self.db.read_bytes())
        result = self.ledger.prepare_broker_offline(bad)
        self.assertEqual(result["reason"], "identity-mismatch")
        self.assertEqual(self.ledger.snapshot()["operations"], [])

    def test_union_legacy_seed_denial_and_disjoint_legacy(self):
        req = self.group[4]
        overlapping = admission(replace(req.consent_request.intent, operation_id="different"), expires_utc_ns=2 * DAY_NS, expires_boottime_ns=1000)
        self.denied(lambda: self.seed(self.group, admissions=(overlapping,)))
        unrelated = replace(intent("legacy"), bounds=tuple(ReservationBound(w.window_id, 1) for w in self.ws))
        legacy = admission(unrelated, expires_utc_ns=2 * DAY_NS, expires_boottime_ns=1000)
        self.denied(lambda: self.seed(self.group, admissions=(replace(legacy, admission_id=generated(req)),)))
        self.seed(self.group, admissions=(legacy,))
        self.assertEqual(self.ledger.prepare(unrelated, legacy.admission_id)["status"], "prepared")
        self.assertEqual(self.ledger.claim_offline(unrelated.operation_id, "legacy-claim")["status"], "claimed")
        self.assertEqual(self.ledger.prepare_broker_offline(req)["status"], "prepared")

    def test_consent_denial_and_quota_freshness(self):
        self.seed(self.group, locked=True)
        result = self.ledger.prepare_broker_offline(self.group[4])
        self.assertEqual(result["reason"], "consent-denied")
        self.assertEqual(self.ledger.snapshot()["broker_outbox"][0]["event"]["event_type"], "broker.denied")
        self.assertEqual(self.ledger.snapshot()["reservations"], [])

    def test_warning_and_no_actual_claim(self):
        group = broker_facts(self.ws, amount=6)
        self.seed(group)
        result = self.ledger.prepare_broker_offline(group[4])
        self.assertEqual(result["warning_window_ids"], ["daily"])
        self.assertTrue(self.ledger.snapshot()["broker_outbox"][0]["event"]["notification_required"])
        self.assertEqual(self.ledger.snapshot()["claims"], [])

    def test_atomic_fault_and_postcommit_exact_replay(self):
        req = self.group[4]
        self.seed(self.group)
        connect = sqlite3.connect
        class Failure(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO broker_outbox"):
                    raise ValueError("synthetic failure")
                return super().execute(sql, parameters)

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Failure)):
            self.denied(lambda: self.ledger.prepare_broker_offline(req), LedgerStorageError)

        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.prepare_broker_offline(req)
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.prepare_broker_offline(req)["status"], "duplicate")
        self.assertEqual(len(self.ledger.snapshot()["operations"]), 1)

    def test_silent_omitted_denial_notice_is_storage_failure(self):
        req = self.group[4]
        self.seed(self.group, locked=True)
        connect = sqlite3.connect

        class OmittedWrites(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith(("INSERT INTO broker_audit", "INSERT INTO broker_outbox", "INSERT INTO broker_decisions")):
                    # A failed journal must not produce a fake durable denial,
                    # even when all three missing rows leave consistent emptiness.
                    return super().execute("SELECT 1")
                return super().execute(sql, parameters)

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=OmittedWrites)):
            self.denied(lambda: self.ledger.prepare_broker_offline(req), LedgerStorageError)
        self.assertEqual(self.ledger.snapshot()["broker_decisions"], [])
        self.assertEqual(self.ledger.snapshot()["broker_outbox"], [])
        intact = self.ledger.prepare_broker_offline(req)
        self.assertEqual(intact["reason"], "consent-denied")
        self.assertIsNotNone(intact["broker_outbox_id"])
        self.assertEqual(self.ledger.snapshot()["broker_outbox"][0]["event"]["result"], intact)

    def test_checkpoint_and_missing_capability_use(self):
        req = self.group[4]
        self.seed(self.group)
        directory = self.workspace / "checkpoint"
        directory.mkdir(mode=0o700)
        path = directory / "backup.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.ledger.prepare_broker_offline(req)
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["live-state-diverged", "unsettled-operation"])
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("DELETE FROM broker_capability_uses")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.prepare_broker_offline(req)
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
