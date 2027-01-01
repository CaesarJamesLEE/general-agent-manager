"""Direct offline consent revocation fences registered synthetic watches atomically."""

from contextlib import closing
from dataclasses import replace
import sqlite3
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerRejected, LedgerStorageError,
                        OfflineCheckpointBinding, encode_offline_broker_frame)
from test_ledger_b1b import measurement, terminal
from test_ledger_wp2b import CLOCK, NOW
import test_watchdog_wp4a1 as watchdog_fixtures


class DirectRevocationTest(unittest.TestCase):
    def setUp(self):
        self.f = watchdog_fixtures.WatchdogTest()
        self.f.setUp()
        self.addCleanup(self.f.doCleanups)
        self.ledger, self.db, self.workspace = self.f.ledger, self.f.db, self.f.workspace

    def registered(self, *events):
        self.f.seed(*events)
        self.f.claim()
        result = self.ledger.register_offline_watch_run(self.f.run)
        self.assertEqual(result["status"], "registered")
        self.assertIsNone(result["stop_id"])

    def revoke(self):
        return self.ledger.revoke_offline(self.f.group[3])

    def test_immediate_bound_worker_fence_and_exact_replay(self):
        event = self.f.event("heartbeat")
        self.registered(event)
        sid = self.ledger.open_offline_worker(self.f.binding)["session_id"]
        before = self.ledger.snapshot()
        self.f.advance(11)
        result = self.revoke()
        self.assertEqual(result["status"], "revoked")
        snap = self.ledger.snapshot()
        stop = snap["watch_stops"][0]
        self.assertEqual(stop["reason"], "consent-denied")
        self.assertEqual(stop["trigger_clock"]["boottime_ns"], CLOCK.boottime_ns + 11)
        self.assertEqual(stop["fenced_generation"], stop["original_generation"] + 1)
        self.assertFalse(stop["dispatch_allowed"])
        self.assertEqual(stop["termination_state"], "Unknown")
        self.assertEqual(len(snap["watch_outbox"]), 1)
        self.assertEqual(len(snap["watch_audit"]), 1)
        self.assertEqual(snap["reservations"], before["reservations"])
        self.assertEqual(self.ledger.exchange_offline_broker_frame(sid, encode_offline_broker_frame(self.f.message))["status"], "denied")
        self.assertEqual(self.ledger.record_offline_watch_event(event)["stop_id"], stop["stop_id"])
        raw = self.db.read_bytes()
        self.assertEqual(Ledger(self.workspace, self.db).revoke_offline(self.f.group[3]), {**result, "status": "duplicate"})
        self.assertEqual(self.ledger.tick_offline_watchdog()["stop_ids"], [stop["stop_id"]])
        self.assertEqual(raw, self.db.read_bytes())

    def test_prior_stop_preserved_and_later_clock_latch_inert(self):
        self.registered()
        self.revoke()
        prior = self.ledger.snapshot()["watch_stops"]
        self.ledger._observe_offline_clock(ClockSample("boot", NOW - 1, CLOCK.boottime_ns + 1))
        self.assertEqual(prior[0]["reason"], "consent-denied")
        self.assertEqual(self.ledger.snapshot()["watch_stops"], prior)
        self.assertEqual(self.ledger.tick_offline_watchdog()["stop_ids"], [prior[0]["stop_id"]])

    def test_ordinary_prior_stop_not_overwritten(self):
        self.registered()
        self.f.advance(11)
        self.ledger.tick_offline_watchdog()
        before = self.ledger.snapshot()["watch_stops"]
        self.f.advance(12)
        self.revoke()
        self.assertEqual(before[0]["reason"], "disconnect")
        self.assertEqual(self.ledger.snapshot()["watch_stops"], before)

    def test_late_register_and_already_settled_watch(self):
        i = self.f.group[4].consent_request.intent
        receipt = replace(terminal(i, "terminal"), observed_utc_ns=NOW, observed_boottime_ns=CLOCK.boottime_ns)
        settlement = measurement(i, receipt, "settlement", (1, 1))
        self.f.seed(receipts=(receipt,), settlements=(settlement,))
        self.f.claim()
        self.ledger.record_offline_receipt(receipt)
        self.ledger.settle_offline(settlement)
        self.revoke()
        self.assertEqual(self.ledger.snapshot()["watch_runs"], [])
        self.f.advance(1)
        result = self.ledger.register_offline_watch_run(self.f.run)
        self.assertIsNotNone(result["stop_id"])
        self.assertEqual(self.ledger.snapshot()["watch_stops"][0]["reason"], "consent-denied")

    def test_paused_registered_settled_watch_is_fenced(self):
        i = self.f.group[4].consent_request.intent
        receipt = replace(terminal(i, "terminal"), observed_utc_ns=NOW, observed_boottime_ns=CLOCK.boottime_ns)
        settlement = measurement(i, receipt, "settlement", (1, 1))
        pause = self.f.event("pause", "pause")
        self.f.seed(pause, receipts=(receipt,), settlements=(settlement,))
        self.f.claim()
        self.ledger.register_offline_watch_run(self.f.run)
        self.ledger.record_offline_watch_event(pause)
        self.ledger.record_offline_receipt(receipt)
        self.ledger.settle_offline(settlement)
        self.revoke()
        snap = self.ledger.snapshot()
        self.assertEqual(snap["watch_stops"][0]["reason"], "consent-denied")
        self.assertEqual(snap["watch_runs"][0]["location"], "remote")
        self.assertIsNotNone(snap["watch_runs"][0]["pause_clock"])

    def test_atomic_watch_or_consent_omission_and_coverage(self):
        self.registered()
        connect = sqlite3.connect
        for prefix in ("INSERT INTO watch_audit", "INSERT INTO watch_outbox", "INSERT INTO watch_stops",
                       "UPDATE watch_runs SET current_generation", "INSERT INTO consent_audit", "INSERT INTO consent_outbox"):
            with self.subTest(prefix=prefix):
                class Omitted(sqlite3.Connection):
                    def execute(self, sql, parameters=()):
                        if sql.startswith(prefix):
                            return super().execute("SELECT 1")
                        return super().execute(sql, parameters)
                with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Omitted)):
                    self.f.denied(self.revoke, LedgerStorageError)
        with patch.object(Ledger, "_watch_apply_stop", return_value=None):
            self.f.denied(self.revoke, LedgerStorageError)
        self.assertEqual(self.revoke()["status"], "revoked")

    def test_postcommit_loss_and_checkpoint_divergence(self):
        self.registered()
        directory = self.workspace / "checkpoint"
        directory.mkdir(mode=0o700)
        path = directory / "before.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.assertEqual(manifest.schema_version, 11)
        connect = sqlite3.connect
        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")
        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.revoke()
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.revoke()["status"], "duplicate")
        self.assertEqual(len(self.ledger.snapshot()["watch_stops"]), 1)
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["live-state-diverged", "unsettled-operation", "unverified-watch-termination"])

    def test_missing_revoke_fence_and_old_schema_fail_closed(self):
        self.registered()
        self.revoke()
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE watch_runs SET fenced=0,stop_id=NULL,current_generation=lease_generation,logical_state='tracking'")
            con.execute("DELETE FROM watch_stops")
            con.execute("DELETE FROM watch_audit")
            con.execute("DELETE FROM watch_outbox")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("PRAGMA user_version=9")
        raw = self.db.read_bytes()
        with patch("gam.ledger.sqlite3.connect", side_effect=AssertionError("old schema opened")):
            with self.assertRaises(LedgerRejected):
                Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
