"""Public synthetic claim/receipt journal tests; no real provider or effect."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        OfflineReceipt)
from test_ledger import admission, intent, windows


def receipt(i, name, seq=1, **changes):
    r = OfflineReceipt(name, "src-" + name, seq, "fixture", i.operation_id, i.project_id, i.task_id,
                       i.attempt_id, i.run_id, i.lease_generation, i.security_epoch, i.consent_revision,
                       i.policy_revision, "boot", 10, 10, None, "unknown", "e" * 64)
    return replace(r, **changes)


class JournalTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)
        self.i = intent("a")

    def seed(self, *receipts, extra=(), **kwargs):
        self.ledger._seed_offline_fixture(clock=ClockSample("boot", 10, 10), windows=windows(),
                                          admissions=(admission(self.i), *extra), receipts=tuple(receipts), **kwargs)
        return self.ledger.prepare(self.i, "grant-a")

    def no_change(self, callback, exc=LedgerRejected):
        snap, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exc):
            callback()
        self.assertEqual(snap, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_claim_and_prepare_replay(self):
        prepared = self.seed()
        claim = self.ledger.claim_offline("a", "claim-a")
        self.assertEqual(claim["status"], "claimed")
        self.assertFalse(claim["dispatch_allowed"])
        self.ledger._observe_offline_clock(ClockSample("boot", 100, 100))
        self.ledger = Ledger(self.workspace, self.db)
        before = self.db.read_bytes()
        self.assertEqual(self.ledger.claim_offline("a", "claim-a"), {**claim, "status": "duplicate"})
        self.assertEqual(self.ledger.prepare(self.i, "grant-a"), {**prepared, "status": "duplicate"})
        self.assertEqual(before, self.db.read_bytes())
        self.no_change(lambda: self.ledger.claim_offline("a", "other"), LedgerConflict)
        self.assertEqual(self.ledger.snapshot()["operations"][0]["outcome"], "unknown")

    def test_claim_expiry_and_clock_latch(self):
        self.seed()
        self.ledger._observe_offline_clock(ClockSample("boot", 100, 10))
        self.no_change(lambda: self.ledger.claim_offline("a", "claim"))
        self.ledger._observe_offline_clock(ClockSample("new-boot", 101, 11))
        self.no_change(lambda: self.ledger.claim_offline("a", "claim"))

    def test_receipt_sequence_terminal_and_reference(self):
        r1 = receipt(self.i, "one", external_ref="ref")
        r2 = receipt(self.i, "two", 2, external_ref="ref", outcome="confirmed-succeeded")
        r3 = receipt(self.i, "three", 3, external_ref="ref")
        collision = replace(r1, event_id="collision")
        dropped_ref = receipt(self.i, "no-ref", 2)
        self.seed(r1, r2, r3, collision, dropped_ref)
        self.ledger.claim_offline("a", "claim")
        self.no_change(lambda: self.ledger.record_offline_receipt(r2))
        first = self.ledger.record_offline_receipt(r1)
        self.no_change(lambda: self.ledger.record_offline_receipt(collision), LedgerConflict)
        self.no_change(lambda: self.ledger.record_offline_receipt(dropped_ref))
        second = self.ledger.record_offline_receipt(r2)
        self.no_change(lambda: self.ledger.record_offline_receipt(r3), LedgerConflict)
        self.assertEqual(self.ledger.record_offline_receipt(r1), {**first, "status": "duplicate"})
        self.assertEqual(self.ledger.record_offline_receipt(r2), {**second, "status": "duplicate"})
        snap = self.ledger.snapshot()
        self.assertEqual(snap["operations"][0]["outcome"], "confirmed-succeeded")
        self.assertEqual(snap["cursors"][0]["sequence"], 2)
        self.assertEqual(len(snap["outbox"]), 4)
        self.assertEqual([w["reserved_total"] for w in snap["windows"]], [4, 4])
        self.assertEqual(snap["tasks"][0]["status"], "prepared")

    def test_historical_fact_after_latch_and_expiry(self):
        r = receipt(self.i, "not-started", observed_utc_ns=101, observed_boottime_ns=101,
                    outcome="confirmed-not-started")
        self.seed(r)
        self.ledger.claim_offline("a", "claim")
        self.ledger._observe_offline_clock(ClockSample("boot", 101, 101))
        self.ledger._observe_offline_clock(ClockSample("boot", 99, 102))
        self.ledger = Ledger(self.workspace, self.db)
        response = self.ledger.record_offline_receipt(r)
        self.assertEqual(response["outcome"], "confirmed-not-started")
        self.assertFalse(self.ledger.snapshot()["clock"]["trusted"])
        self.assertEqual([w["reserved_total"] for w in self.ledger.snapshot()["windows"]], [4, 4])

    def test_denied_identity_fixture_and_temporal_bounds(self):
        valid = receipt(self.i, "good")
        cross = replace(valid, event_id="cross", project_id="other")
        ahead = replace(valid, event_id="ahead", observed_boottime_ns=11)
        self.seed(valid, cross, ahead)
        self.no_change(lambda: self.ledger.record_offline_receipt(valid))
        self.ledger.claim_offline("a", "claim")
        for r in (cross, ahead, replace(valid, evidence_digest="f" * 64), replace(valid, sequence=True),
                  replace(valid, external_ref="../bad"), replace(valid, event_id="unseeded")):
            self.no_change(lambda: self.ledger.record_offline_receipt(r))

    def test_ack_is_only_transport(self):
        r = receipt(self.i, "one")
        p = self.seed(r)
        ack = self.ledger.ack_offline_outbox(p["outbox_ids"][0], "ack")
        self.assertEqual(ack["status"], "acknowledged")
        before = self.db.read_bytes()
        self.assertEqual(self.ledger.ack_offline_outbox(p["outbox_ids"][0], "ack"), {**ack, "status": "duplicate"})
        self.assertEqual(before, self.db.read_bytes())
        claim = self.ledger.claim_offline("a", "claim")
        self.no_change(lambda: self.ledger.ack_offline_outbox(claim["outbox_id"], "ack"), LedgerConflict)
        self.no_change(lambda: self.ledger.ack_offline_outbox(p["outbox_ids"][0], "other"), LedgerConflict)
        self.ledger.record_offline_receipt(r)
        snap = self.ledger.snapshot()
        self.assertEqual(len(snap["audit"]), 3)
        self.assertEqual(sum(o["delivery_status"] == "delivered" for o in snap["outbox"]), 1)

    def test_missing_ack_or_delivery_marker_fails_closed(self):
        prepared = self.seed()
        outbox_id = prepared["outbox_ids"][0]
        self.ledger.ack_offline_outbox(outbox_id, "ack")
        # Synthetic corruption on one side of the durable correspondence.
        # No normal product method can remove an ACK or its marker.
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("DELETE FROM acks WHERE ack_id='ack'")
        before = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        with self.assertRaises(LedgerRejected):
            self.ledger.ack_offline_outbox(outbox_id, "different")
        self.assertEqual(before, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("INSERT INTO acks VALUES (?,?)", ("ack", outbox_id))
            con.execute("UPDATE outbox SET delivery_status='pending',ack_id=NULL WHERE outbox_id=?", (outbox_id,))
        before = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        with self.assertRaises(LedgerRejected):
            self.ledger.ack_offline_outbox(outbox_id, "ack")
        self.assertEqual(before, self.db.read_bytes())

    def test_atomic_mutations_and_postcommit_replay(self):
        r = receipt(self.i, "one")
        self.seed(r)
        connect = sqlite3.connect
        def fault(prefix, callback):
            class Failure(sqlite3.Connection):
                def execute(self, sql, parameters=()):
                    if sql.startswith(prefix):
                        raise ValueError("synthetic write failure")
                    return super().execute(sql, parameters)

            with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Failure)):
                self.no_change(callback, LedgerStorageError)

        fault("UPDATE operations", lambda: self.ledger.claim_offline("a", "claim"))
        self.ledger.claim_offline("a", "claim")
        fault("INSERT INTO cursors", lambda: self.ledger.record_offline_receipt(r))
        result = self.ledger.record_offline_receipt(r)
        fault("INSERT INTO acks", lambda: self.ledger.ack_offline_outbox(result["outbox_id"], "ack"))
        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost acknowledgment")

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.ack_offline_outbox(result["outbox_id"], "ack")
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.ack_offline_outbox(result["outbox_id"], "ack")["status"], "duplicate")
        self.assertEqual(len(self.ledger.snapshot()["acks"]), 1)

    def test_missing_child_and_old_schema(self):
        r = receipt(self.i, "one")
        self.seed(r)
        self.ledger.claim_offline("a", "claim")
        self.ledger.record_offline_receipt(r)
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("DELETE FROM cursors")
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("PRAGMA user_version=1")
        before = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(before, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
