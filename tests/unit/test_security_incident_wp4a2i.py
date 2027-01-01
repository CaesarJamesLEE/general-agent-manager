"""Synthetic global lock is sticky, journaled, and never runtime proof."""

from contextlib import closing
from dataclasses import replace
import sqlite3
import unittest
from unittest.mock import patch

from gam.ledger import ClockSample, Ledger, LedgerRejected, LedgerStorageError, MAX_INT, OfflineSecurityIncident
from test_ledger_wp2b import CLOCK, NOW
import test_watchdog_wp4a1 as watchdog_fixtures


class SecurityIncidentTest(unittest.TestCase):
    def setUp(self):
        self.f = watchdog_fixtures.WatchdogTest()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.ledger, self.db, self.workspace = self.f.ledger, self.f.db, self.f.workspace
        self.first = OfflineSecurityIncident("incident-one", 1, "a" * 64)
        self.second = OfflineSecurityIncident("incident-two", 2, "b" * 64)

    def seed(self, *events, incidents=None, epoch=1, locked=False):
        f = self.f
        p, d, cap, revoke, req = f.group
        self.ledger._seed_offline_fixture(clock=CLOCK, windows=f.ws, admissions=(), principals=(p,), decisions=(d,),
            capabilities=(cap,), revocations=(revoke,), quota_policies=(f.policy,), quota_observations=f.obs,
            quota_requests=(req.quota_request,), broker_requests=(req,), worker_specs=(f.spec,), worker_bindings=(f.binding,),
            broker_frames=(f.frame,), watchdog_configs=(f.config,), watch_runs=(f.run,), watch_events=tuple(events),
            security_epoch=epoch, locked=locked, security_incidents=(self.first, self.second) if incidents is None else incidents)

    def lock(self, incident=None):
        return self.ledger.lock_offline_security(self.first if incident is None else incident)

    def test_global_priority_and_first_cause_replay(self):
        heartbeat = self.f.event("heartbeat")
        self.seed(heartbeat)
        self.f.claim()
        self.ledger.register_offline_watch_run(self.f.run)
        self.ledger.record_offline_watch_event(heartbeat)
        self.ledger.open_offline_worker(self.f.binding)
        self.f.advance(11)
        self.ledger._observe_offline_clock(ClockSample("boot", NOW, CLOCK.boottime_ns))
        result = self.lock()
        snap = self.ledger.snapshot()
        self.assertEqual(result["status"], "locked")
        self.assertEqual(snap["watch_stops"][0]["reason"], "security-locked")
        self.assertFalse(snap["watch_stops"][0]["trigger_clock"]["trusted"])
        self.assertEqual(result["stop_ids"], [snap["watch_stops"][0]["stop_id"]])
        self.assertEqual(snap["security_incidents"][0]["manifest"]["counts"]["watch-event"], 1)
        self.assertEqual(snap["security_audit"][0]["event"], snap["security_outbox"][0]["event"])
        second = self.lock(self.second)
        self.assertEqual(result["stop_ids"], second["stop_ids"])
        raw = self.db.read_bytes()
        self.assertEqual(Ledger(self.workspace, self.db).lock_offline_security(self.first), {**result, "status": "duplicate"})
        self.assertEqual(raw, self.db.read_bytes())
        self.assertEqual(self.ledger.snapshot()["watch_stops"], snap["watch_stops"])

    def test_untracked_then_late_registration_and_history(self):
        self.seed()
        self.f.claim()
        receipt = self.lock()
        self.assertEqual(receipt["untracked_claim_ids"], [self.f.binding.claim_id])
        self.assertEqual(receipt["stop_ids"], [])
        reg = self.ledger.register_offline_watch_run(self.f.run)
        self.assertIsNotNone(reg["stop_id"])
        self.assertEqual(self.ledger.snapshot()["untracked_claim_ids"], [])
        self.assertEqual(self.lock()["untracked_claim_ids"], receipt["untracked_claim_ids"])
        self.assertEqual(self.lock(self.second)["stop_ids"], [reg["stop_id"]])
        self.assertEqual(self.ledger.snapshot()["security_incidents"][0]["registered_run_ids"], [])
        self.assertEqual(self.ledger.snapshot()["security_incidents"][1]["registered_run_ids"], [self.f.run.run_id])

    def test_lock_between_prepare_and_claim(self):
        self.seed()
        request = self.f.group[4]
        self.assertEqual(self.ledger.prepare_broker_offline(request)["status"], "prepared")
        self.lock()
        result = self.ledger.claim_broker_offline(request, self.f.binding.claim_id)
        self.assertEqual(result["status"], "denied")
        self.assertEqual(result["reason"], "consent-denied")
        self.assertEqual(self.ledger.snapshot()["claims"], [])
        self.assertEqual(self.ledger.prepare_broker_offline(request)["status"], "duplicate")

    def test_initial_locked_saturating_sequence_and_denials(self):
        one = replace(self.first, expected_epoch=MAX_INT)
        two = replace(self.second, expected_epoch=MAX_INT)
        self.seed(incidents=(one, two), epoch=MAX_INT, locked=True)
        raw = self.db.read_bytes()
        self.assertEqual(self.lock(self.first)["status"], "denied")
        self.assertEqual(raw, self.db.read_bytes())
        for incident in (one, two):
            self.assertEqual(self.lock(incident)["security_epoch"], MAX_INT)
        snap = self.ledger.snapshot()
        self.assertEqual(snap["security_history"]["head_seq"], 2)
        self.assertEqual(snap["security_incidents"][1]["prev_incident_id"], one.incident_id)
        self.assertFalse(any(snap["security_incidents"][0]["manifest"]["counts"].values()))
        self.assertIsNone(snap["security_incidents"][1]["manifest"])

    def test_fault_rollback_and_no_fake_receipt(self):
        self.seed()
        self.f.claim()
        self.ledger.register_offline_watch_run(self.f.run)
        connect = sqlite3.connect
        for sql_prefix in ("INSERT INTO security_incidents", "INSERT INTO security_outbox", "UPDATE security SET", "UPDATE security_history SET", "INSERT INTO watch_stops"):
            with self.subTest(sql_prefix=sql_prefix):
                class Omitted(sqlite3.Connection):
                    def execute(self, sql, parameters=()):
                        if sql.startswith(sql_prefix):
                            return super().execute("SELECT 1")
                        return super().execute(sql, parameters)
                with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Omitted)):
                    self.f.denied(self.lock, LedgerStorageError)
        with patch.object(Ledger, "_watch_apply_stop", return_value=None):
            self.f.denied(self.lock, LedgerStorageError)
        self.assertEqual(self.lock()["status"], "locked")

    def test_manifest_and_anchor_tamper_fail_closed(self):
        self.seed()
        self.f.claim()
        self.lock()
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE security_history SET head_seq=0")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE security_history SET head_seq=1")
            con.execute("UPDATE security_incidents SET manifest_digest=?", ("0" * 64,))
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
