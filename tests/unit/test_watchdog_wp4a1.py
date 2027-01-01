"""Offline watchdog tracking, sticky fencing and synthetic timeout evidence."""

from contextlib import closing
from dataclasses import asdict, replace
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerRejected, LedgerStorageError, MAX_INT,
                        OfflineCheckpointBinding, OfflineWatchdogConfig, OfflineWatchEvent, OfflineWatchRun,
                        encode_offline_broker_frame)
from test_ledger_b1b import measurement, terminal
from test_ledger_wp2b import CLOCK, NOW
import test_worker_broker_wp3a as worker_fixtures


class WatchdogTest(unittest.TestCase):
    def setUp(self):
        # Reuse public fixture construction, not unrelated test methods.
        fixture = worker_fixtures.WorkerTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.ledger, self.workspace, self.db = fixture.ledger, fixture.workspace, fixture.db
        self.ws, self.obs, self.policy = fixture.ws, fixture.obs, fixture.policy
        self.group, self.spec, self.binding = fixture.group, fixture.spec, fixture.binding
        self.frame, self.message = fixture.fixture, fixture.message
        self.config = OfflineWatchdogConfig("watch-config", "watch-revision", "UTC", 10, 20)
        self.run = OfflineWatchRun(self.group[4].consent_request.intent.run_id, self.binding.broker_request_id,
                                   self.binding.operation_id, self.binding.claim_id, self.binding.binding_id,
                                   self.session_id(), self.config.config_id, self.binding.ownership_token, "remote")

    def session_id(self):
        doc = json.dumps(asdict(self.binding), sort_keys=True, separators=(",", ":"), allow_nan=False)
        return hashlib.sha256(("gam-offline-worker-session-v1:" + doc).encode()).hexdigest()

    def event(self, name, kind="heartbeat", **kw):
        i = self.group[4].consent_request.intent
        return replace(OfflineWatchEvent(name, self.run.run_id, self.run.ownership_token, i.lease_generation,
                                         i.security_epoch, kind, "b" * 64), **kw)

    def seed(self, *events, runs=None, receipts=(), settlements=()):
        p, d, cap, revoke, req = self.group
        self.ledger._seed_offline_fixture(clock=CLOCK, windows=self.ws, admissions=(), principals=(p,), decisions=(d,),
                                          capabilities=(cap,), revocations=(revoke,), quota_policies=(self.policy,), quota_observations=self.obs,
                                          quota_requests=(req.quota_request,), broker_requests=(req,), receipts=receipts, settlements=settlements,
                                          worker_specs=(self.spec,), worker_bindings=(self.binding,), broker_frames=(self.frame,),
                                          watchdog_configs=(self.config,), watch_runs=(self.run,) if runs is None else runs, watch_events=tuple(events))

    def claim(self):
        req = self.group[4]
        self.assertEqual(self.ledger.prepare_broker_offline(req)["status"], "prepared")
        self.assertEqual(self.ledger.claim_broker_offline(req, self.binding.claim_id)["status"], "claimed")

    def advance(self, elapsed):
        self.ledger._observe_offline_clock(ClockSample("boot", NOW + elapsed, CLOCK.boottime_ns + elapsed))

    def denied(self, callback, exception=LedgerRejected):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exception):
            callback()
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_register_before_open_and_heartbeat_equality(self):
        event, late = self.event("heartbeat"), self.event("late")
        self.seed(event, late)
        self.claim()
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "denied")
        registered = self.ledger.register_offline_watch_run(self.run)
        self.assertEqual(registered["status"], "registered")
        self.assertIsNone(registered["stop_id"])
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "bound")
        self.advance(10)
        first = self.ledger.record_offline_watch_event(event)
        self.assertEqual(first["status"], "recorded")
        self.advance(21)
        result = self.ledger.record_offline_watch_event(late)
        self.assertEqual(result["status"], "denied")
        self.assertIsNotNone(result["stop_id"])
        snap = self.ledger.snapshot()
        self.assertEqual(snap["watch_stops"][0]["reason"], "disconnect")
        self.assertEqual(snap["watch_runs"][0]["logical_state"], "failed")
        self.assertEqual(snap["watch_runs"][0]["last_contact_clock"], first["observed_clock"])
        self.assertEqual(snap["watch_runs"][0]["termination_state"], "Unknown")
        self.assertEqual(self.ledger.record_offline_watch_event(late), result)
        self.assertEqual(self.ledger.record_offline_watch_event(event), {**first, "status": "duplicate"})
        self.assertEqual(self.ledger.register_offline_watch_run(self.run), {**registered, "status": "duplicate"})
        self.assertEqual(self.ledger.tick_offline_watchdog()["stop_ids"], [result["stop_id"]])

    def test_delayed_registration_and_no_new_worker(self):
        self.seed()
        self.claim()
        self.advance(11)
        result = self.ledger.register_offline_watch_run(self.run)
        self.assertIsNotNone(result["stop_id"])
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "denied")
        self.assertEqual(self.ledger.register_offline_watch_run(self.run), {**result, "status": "duplicate"})
        self.assertEqual(self.ledger.snapshot()["worker_sessions"], [])

    def test_pause_heartbeat_and_client_closed_inert(self):
        self.config = replace(self.config, disconnect_ns=30)
        pause, heartbeat, closed, repeated = self.event("pause", "pause"), self.event("hb"), self.event("closed", "client-closed"), self.event("repeat", "pause")
        self.seed(pause, heartbeat, closed, repeated)
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        self.advance(5)
        self.ledger.record_offline_watch_event(pause)
        self.advance(10)
        self.ledger.record_offline_watch_event(closed)
        self.advance(25)
        self.ledger.record_offline_watch_event(heartbeat)
        self.assertEqual(self.ledger.record_offline_watch_event(repeated)["status"], "denied")
        self.assertEqual(self.ledger.tick_offline_watchdog()["stop_ids"], [])
        self.advance(26)
        stop = self.ledger.tick_offline_watchdog()["stop_ids"][0]
        snapshot = self.ledger.snapshot()
        self.assertEqual(snapshot["watch_stops"][0]["reason"], "pause")
        self.assertEqual(snapshot["watch_runs"][0]["logical_state"], "sleep-requested")
        self.assertTrue(snapshot["watch_runs"][0]["checkpoint_required"])
        self.assertIsNone(snapshot["watch_runs"][0]["checkpoint_ref"])
        self.assertEqual(snapshot["watch_runs"][0]["pause_clock"]["boottime_ns"], CLOCK.boottime_ns + 5)
        self.assertEqual(self.ledger.tick_offline_watchdog()["stop_ids"], [stop])

    def test_open_exchange_fences_before_tick(self):
        self.seed()
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        sid = self.ledger.open_offline_worker(self.binding)["session_id"]
        self.advance(11)
        frame = encode_offline_broker_frame(self.message)
        result = self.ledger.exchange_offline_broker_frame(sid, frame)
        self.assertEqual(result["status"], "denied")
        self.assertIsNone(result["response"])
        self.assertIsNone(result["reason"])
        snap = self.ledger.snapshot()
        self.assertEqual(snap["broker_frame_decisions"], [])
        self.assertFalse(snap["worker_sessions"][0]["closed"])
        self.assertEqual(len(snap["watch_stops"]), 1)
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "duplicate")

    def test_original_provenance_first_and_clock_latch_priority(self):
        wrong = self.event("wrong", lease_generation=0)
        right = self.event("right")
        self.seed(wrong, right)
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        self.ledger._observe_offline_clock(ClockSample("boot", NOW - 1, CLOCK.boottime_ns + 1))
        raw = self.db.read_bytes()
        self.assertIsNone(self.ledger.record_offline_watch_event(wrong)["stop_id"])
        self.assertEqual(raw, self.db.read_bytes())
        self.ledger.revoke_offline(self.group[3])
        stop = self.ledger.snapshot()["watch_stops"][0]
        result = self.ledger.record_offline_watch_event(right)
        self.assertEqual(result["stop_id"], stop["stop_id"])
        self.assertEqual(self.ledger.snapshot()["watch_stops"][0]["reason"], "clock-untrusted")
        self.assertFalse(self.ledger.snapshot()["watch_stops"][0]["trigger_clock"]["trusted"])

    def test_revoke_before_timeout_priority(self):
        self.seed()
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        self.ledger.revoke_offline(self.group[3])
        self.advance(11)
        self.ledger.tick_offline_watchdog()
        self.assertEqual(self.ledger.snapshot()["watch_stops"][0]["reason"], "consent-denied")

    def test_registration_of_already_settled_run_and_checkpoint_blocker(self):
        i = self.group[4].consent_request.intent
        receipt = replace(terminal(i, "terminal"), observed_utc_ns=NOW, observed_boottime_ns=CLOCK.boottime_ns)
        settlement = measurement(i, receipt, "settlement", (1, 1))
        self.seed(receipts=(receipt,), settlements=(settlement,))
        self.claim()
        self.ledger.record_offline_receipt(receipt)
        self.ledger.settle_offline(settlement)
        directory = self.workspace / "checkpoint"
        directory.mkdir(mode=0o700)
        path = directory / "watch.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.advance(11)
        result = self.ledger.register_offline_watch_run(self.run)
        self.assertIsNotNone(result["stop_id"])
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["live-state-diverged", "unverified-watch-termination"])

    def test_deadline_overflow_and_forged_seed(self):
        self.denied(lambda: self.seed(runs=(replace(self.run, session_id="forged"),)))
        self.config = replace(self.config, disconnect_ns=MAX_INT)
        self.seed()
        self.claim()
        result = self.ledger.register_offline_watch_run(self.run)
        self.assertIsNotNone(result["stop_id"])
        snapshot = self.ledger.snapshot()
        self.assertEqual(snapshot["watch_stops"][0]["reason"], "clock-untrusted")
        self.assertIsNone(snapshot["watch_runs"][0]["disconnect_deadline"])

    def assert_prospective_overflow(self, kind):
        duration = MAX_INT - max(NOW, CLOCK.boottime_ns)
        self.config = replace(self.config, disconnect_ns=duration, pause_ns=duration)
        prior, event = self.event("before"), self.event("overflow", kind)
        self.seed(prior, event)
        self.claim()
        registered = self.ledger.register_offline_watch_run(self.run)
        self.assertIsNone(registered["stop_id"])
        self.assertEqual(self.ledger.record_offline_watch_event(prior)["status"], "recorded")
        self.advance(1)
        before = self.ledger.snapshot()
        result = self.ledger.record_offline_watch_event(event)
        self.assertEqual(result["status"], "denied")
        self.assertIsNone(result["observed_clock"])
        self.assertIsNotNone(result["stop_id"])
        after = self.ledger.snapshot()
        self.assertEqual(after["watch_events"], before["watch_events"])
        for name in ("last_contact_clock", "pause_clock", "disconnect_deadline", "pause_deadline"):
            self.assertEqual(after["watch_runs"][0][name], before["watch_runs"][0][name])
        stop = after["watch_stops"][0]
        self.assertEqual(stop["reason"], "clock-untrusted")
        self.assertTrue(stop["trigger_clock"]["trusted"])
        raw = self.db.read_bytes()
        self.assertEqual(Ledger(self.workspace, self.db).record_offline_watch_event(event), result)
        self.assertEqual(raw, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con:
            original = con.execute("SELECT rejected_event FROM watch_stops").fetchone()[0]
            digest = con.execute("SELECT digest FROM watch_event_fixtures WHERE event_id=?", (prior.event_id,)).fetchone()[0]
        evidence = json.loads(original)
        for value in (None, {**evidence, "kind": "client-closed"}, {**evidence, "digest": "0" * 64},
                      {**evidence, "event_id": "unknown"}, {"event_id": prior.event_id, "digest": digest, "kind": prior.kind}):
            with self.subTest(evidence=value):
                doc = json.dumps(value, sort_keys=True, separators=(",", ":")) if value is not None else None
                with closing(sqlite3.connect(self.db)) as con, con:
                    con.execute("UPDATE watch_stops SET rejected_event=?", (doc,))
                raw = self.db.read_bytes()
                with self.assertRaises(LedgerRejected):
                    Ledger(self.workspace, self.db)
                self.assertEqual(raw, self.db.read_bytes())
                with closing(sqlite3.connect(self.db)) as con, con:
                    con.execute("UPDATE watch_stops SET rejected_event=?", (original,))
        self.assertEqual(self.ledger.snapshot(), after)

    def test_prospective_heartbeat_overflow(self):
        self.assert_prospective_overflow("heartbeat")

    def test_prospective_pause_overflow(self):
        self.assert_prospective_overflow("pause")

    def test_definitely_overdue_registration_cannot_lack_stop(self):
        self.seed()
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        self.advance(11)
        # Existing genuine tracking may be overdue until evaluated; altering
        # its immutable registration clock must not disguise a missed stop.
        self.assertEqual(self.ledger.snapshot()["watch_stops"], [])
        registered = {"boot_id": "boot", "utc_ns": NOW + 11, "boottime_ns": CLOCK.boottime_ns + 11, "trusted": True}
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE watch_runs SET registered_clock=?", (json.dumps(registered, sort_keys=True, separators=(",", ":")),))
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())

    def test_registration_same_clock_revocation_is_order_ambiguous(self):
        self.seed()
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        self.ledger.revoke_offline(self.group[3])
        stops = Ledger(self.workspace, self.db).snapshot()["watch_stops"]
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["reason"], "consent-denied")
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.tick_offline_watchdog()["stop_ids"], [stops[0]["stop_id"]])
        self.assertEqual(self.ledger.snapshot()["watch_stops"], stops)
        self.assertEqual(self.db.read_bytes(), raw)

    def test_registration_equality_and_ordinary_stop_evidence(self):
        event = self.event("late")
        self.seed(event)
        self.claim()
        self.advance(10)
        self.assertIsNone(self.ledger.register_offline_watch_run(self.run)["stop_id"])
        self.advance(11)
        self.assertIsNotNone(self.ledger.record_offline_watch_event(event)["stop_id"])
        with closing(sqlite3.connect(self.db)) as con, con:
            digest = con.execute("SELECT digest FROM watch_event_fixtures WHERE event_id=?", (event.event_id,)).fetchone()[0]
            evidence = {"event_id": event.event_id, "digest": digest, "kind": event.kind}
            con.execute("UPDATE watch_stops SET rejected_event=?", (json.dumps(evidence, sort_keys=True, separators=(",", ":")),))
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())

    def test_preregistration_same_clock_revocation_stop(self):
        self.seed()
        self.claim()
        self.ledger.revoke_offline(self.group[3])
        result = self.ledger.register_offline_watch_run(self.run)
        self.assertIsNotNone(result["stop_id"])
        self.assertEqual(Ledger(self.workspace, self.db).snapshot()["watch_stops"][0]["reason"], "consent-denied")

    def test_atomic_omission_and_postcommit_loss(self):
        self.seed()
        self.claim()
        self.ledger.register_offline_watch_run(self.run)
        self.advance(11)
        connect = sqlite3.connect
        class Omitted(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO watch_outbox"):
                    return super().execute("SELECT 1")
                return super().execute(sql, parameters)
        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Omitted)):
            self.denied(self.ledger.tick_offline_watchdog, LedgerStorageError)

        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")
        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.tick_offline_watchdog()
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(len(self.ledger.tick_offline_watchdog()["stop_ids"]), 1)
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE watch_runs SET current_generation=lease_generation")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.tick_offline_watchdog()
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
