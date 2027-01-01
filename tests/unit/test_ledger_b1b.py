"""Offline synthetic settlement and overrun regressions."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        MAX_INT, OfflineSettlement, ReservationBound)
from test_ledger import admission, intent, windows
from test_ledger_b1a import receipt


def terminal(i, name, outcome="confirmed-succeeded"):
    return receipt(i, name, outcome=outcome, external_ref=None if outcome == "confirmed-not-started" else "ref-" + name)


def measurement(i, r, name, amounts):
    return OfflineSettlement(name, i.operation_id, r.event_id, "f" * 64,
                             tuple(ReservationBound(b.window_id, amount) for b, amount in zip(i.bounds, amounts)))


class SettlementTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)

    def seed(self, intents, receipts, settlements, limits=None):
        self.ledger._seed_offline_fixture(clock=ClockSample("boot", 10, 10),
                                          windows=windows() if limits is None else limits,
                                          admissions=tuple(admission(i) for i in intents), receipts=tuple(receipts),
                                          settlements=tuple(settlements))

    def prepare(self, i):
        return self.ledger.prepare(i, "grant-" + i.operation_id)

    def claim(self, i):
        return self.ledger.claim_offline(i.operation_id, "claim-" + i.operation_id)

    def record(self, i, r):
        p = self.prepare(i)
        self.claim(i)
        self.ledger.record_offline_receipt(r)
        return p

    def denied(self, callback, exception=LedgerRejected):
        snap, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exception):
            callback()
        self.assertEqual(snap, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_partial_settlement_and_budget_reuse(self):
        a, b, c = intent("a", amount=6), intent("b", amount=6), intent("c", amount=1)
        r = terminal(a, "a-result", "confirmed-failed")
        s = measurement(a, r, "a-measurement", (2, 2))
        self.seed((a, b, c), (r,), (s,))
        prepared = self.record(a, r)
        self.denied(lambda: self.prepare(b))
        response = self.ledger.settle_offline(s)
        self.assertEqual(response["outcome"], "settled")
        snap = self.ledger.snapshot()
        self.assertEqual([w["spent"] for w in snap["windows"]], [2, 2])
        self.assertEqual([w["worker_spent"] for w in snap["windows"]], [2, 2])
        self.assertEqual([w["reserved_total"] for w in snap["windows"]], [0, 0])
        self.assertEqual([r["amount"] for r in snap["reservations"]], [6, 6])
        self.assertEqual([r["actual_amount"] for r in snap["reservations"]], [2, 2])
        self.assertTrue(all(r["reservation_status"] == "settled" for r in snap["reservations"]))
        self.assertEqual(snap["operations"][0]["outcome"], "confirmed-failed")
        self.assertEqual(snap["operations"][0]["settlement_outcome"], "settled")
        self.assertEqual(snap["runs"][0]["status"], "prepared")
        self.prepare(b)
        self.denied(lambda: self.prepare(c))
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.settle_offline(s), {**response, "status": "duplicate"})
        self.assertEqual(self.prepare(a), {**prepared, "status": "duplicate"})
        self.assertEqual(raw, self.db.read_bytes())
        self.denied(lambda: self.ledger.settle_offline(replace(s, settlement_id="different")), LedgerConflict)

    def test_unknown_and_wrong_measurement_denials(self):
        a = intent("a")
        r = receipt(a, "unknown")
        t = replace(terminal(a, "terminal"), sequence=2)
        s = measurement(a, r, "unknown-measured", (1, 1))
        valid = measurement(a, t, "terminal-measured", (1, 1))
        wrong = replace(valid, settlement_id="wrong", usage=(ReservationBound("daily", 1),))
        self.seed((a,), (r, t), (s, valid, wrong))
        self.denied(lambda: self.ledger.settle_offline(s))
        self.record(a, r)
        self.denied(lambda: self.ledger.settle_offline(s))
        self.ledger.record_offline_receipt(t)
        for bad in (s, wrong, replace(valid, evidence_digest="e" * 64), replace(valid, settlement_id="unseeded"),
                    replace(valid, usage=(ReservationBound("daily", True), ReservationBound("weekly", 1))),
                    replace(valid, usage=(ReservationBound("daily", 1), ReservationBound("daily", 1)))):
            self.denied(lambda: self.ledger.settle_offline(bad))
        self.assertEqual(self.ledger.snapshot()["windows"][0]["reserved_total"], 4)

    def test_expired_zero_not_started(self):
        a = intent("a")
        r = terminal(a, "not-started", "confirmed-not-started")
        s = measurement(a, r, "zero", (0, 0))
        bad = measurement(a, r, "nonzero", (1, 0))
        self.seed((a,), (r,), (s, bad))
        self.record(a, r)
        self.ledger._observe_offline_clock(ClockSample("boot", 101, 101))
        self.ledger._observe_offline_clock(ClockSample("boot", 99, 102))
        self.denied(lambda: self.ledger.settle_offline(bad))
        self.assertEqual(self.ledger.settle_offline(s)["status"], "settled")
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual([w["reserved_total"] for w in self.ledger.snapshot()["windows"]], [0, 0])
        self.assertFalse(self.ledger.snapshot()["clock"]["trusted"])

    def test_manager_actual_does_not_charge_worker_reserve(self):
        a, b = intent("a", amount=8, role="project-manager"), intent("b", amount=8)
        r = terminal(a, "result")
        s = measurement(a, r, "measurement", (2, 2))
        self.seed((a, b), (r,), (s,))
        self.record(a, r)
        self.ledger.settle_offline(s)
        self.prepare(b)
        self.assertEqual([w["worker_spent"] for w in self.ledger.snapshot()["windows"]], [0, 0])

    def test_overrun_blocks_pool_and_keeps_all_reservations(self):
        a, b, c = intent("a", amount=2), intent("b", amount=2), intent("c", amount=1)
        d = replace(intent("d", amount=2), pool_id="other", bounds=(ReservationBound("other-window", 2),))
        other = replace(windows()[0], window_id="other-window", pool_id="other")
        r = terminal(a, "result")
        s = measurement(a, r, "overrun", (3, 1))
        self.seed((a, b, c, d), (r,), (s,), (*windows(), other))
        old = self.record(a, r)
        self.prepare(b)
        result = self.ledger.settle_offline(s)
        self.assertEqual(result["status"], "overrun")
        self.ledger = Ledger(self.workspace, self.db)
        self.denied(lambda: self.claim(b))
        self.denied(lambda: self.prepare(c))
        self.prepare(d)
        self.claim(d)
        snap = self.ledger.snapshot()
        affected = [x for x in snap["reservations"] if x["operation_id"] == "a"]
        self.assertTrue(all(x["reservation_status"] == "overrun-held" for x in affected))
        self.assertEqual({x["window_id"]: x["actual_amount"] for x in affected}, {"daily": 3, "weekly": 1})
        self.assertEqual(snap["pool_blocks"][0]["pool_id"], "pool")
        self.assertEqual(self.prepare(a), {**old, "status": "duplicate"})
        self.assertEqual(self.ledger.settle_offline(s), {**result, "status": "duplicate"})

    def test_multiple_overrun_arbitrary_precision(self):
        a, b = intent("a", amount=1), intent("b", amount=1)
        r, t = terminal(a, "a-result"), terminal(b, "b-result")
        s, u = measurement(a, r, "a-overrun", (MAX_INT, MAX_INT)), measurement(b, t, "b-overrun", (MAX_INT, MAX_INT))
        self.seed((a, b), (r, t), (s, u), windows(MAX_INT, 2))
        self.record(a, r)
        self.record(b, t)
        self.ledger.settle_offline(s)
        self.ledger.settle_offline(u)
        snap = self.ledger.snapshot()
        self.assertEqual([w["observed_overrun_total"] for w in snap["windows"]], [2 * MAX_INT] * 2)
        self.assertEqual([w["observed_spent_worker"] for w in snap["windows"]], [2 * MAX_INT] * 2)
        self.assertEqual([w["reserved_total"] for w in snap["windows"]], [2, 2])
        self.assertEqual(snap["pool_blocks"][0]["settlement_id"], "a-overrun")

    def test_missing_block_and_v2_fail_closed(self):
        a = intent("a", amount=1)
        r = terminal(a, "result")
        s = measurement(a, r, "overrun", (2, 1))
        self.seed((a,), (r,), (s,))
        self.record(a, r)
        self.ledger.settle_offline(s)
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("DELETE FROM pool_blocks")
        before = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.settle_offline(s)
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(before, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("INSERT INTO pool_blocks VALUES (?,?)", ("pool", "overrun"))
            con.execute("PRAGMA user_version=2")
        before = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(before, self.db.read_bytes())

    def test_mutation_rollback_and_postcommit_replay(self):
        a = intent("a", amount=1)
        r = terminal(a, "result")
        s = measurement(a, r, "overrun", (2, 1))
        self.seed((a,), (r,), (s,))
        self.record(a, r)
        connect = sqlite3.connect

        class Failure(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO pool_blocks"):
                    raise ValueError("synthetic write failure")
                return super().execute(sql, parameters)

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Failure)):
            self.denied(lambda: self.ledger.settle_offline(s), LedgerStorageError)

        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.settle_offline(s)
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.settle_offline(s)["status"], "duplicate")
        self.assertEqual(len(self.ledger.snapshot()["settlements"]), 1)


if __name__ == "__main__":
    unittest.main()
