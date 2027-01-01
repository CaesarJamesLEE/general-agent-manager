"""Public offline ledger regressions; independently owned tests are separate."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
import os
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, DispatchIntent, Ledger, LedgerConflict,
                        LedgerRejected, LedgerStorageError, OfflineAdmission,
                        ReservationBound, WindowLimit)


def intent(name="one", *, amount=4, role="coder"):
    return DispatchIntent(name, "key-" + name, "project", "task-" + name,
                          "attempt-01", "run-" + name, "worker", "actor", role,
                          "a" * 40, "b" * 40, "c" * 64, "2027-01-02.1", "2027-01-02.1",
                          "consent-1", "policy-1", 1, 1, "pool", "synthetic-target",
                          "d" * 64, (ReservationBound("daily", amount), ReservationBound("weekly", amount)))


def admission(i, **changes):
    return replace(OfflineAdmission("grant-" + i.operation_id, i, "boot", 100, 100, 1), **changes)


def windows(cap=10, reserve=2):
    return tuple(WindowLimit(n, "pool", "tokens", cap, 0, 0, reserve, 0, 100) for n in ("daily", "weekly"))


class LedgerTest(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.workspace = Path(self.temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)

    def seed(self, *ads, clock=ClockSample("boot", 10, 10), limits=None, **kw):
        self.ledger._seed_offline_fixture(clock=clock, windows=windows() if limits is None else limits,
                                          admissions=tuple(ads), **kw)

    def denied(self, i, aid=None, exception=LedgerRejected):
        before = self.ledger.snapshot()
        raw = self.db.read_bytes()
        with self.assertRaises(exception):
            self.ledger.prepare(i, aid or "grant-" + i.operation_id)
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_prepare_and_duplicate_after_expiry(self):
        i = intent()
        self.seed(admission(i))
        receipt = self.ledger.prepare(i, "grant-one")
        self.assertEqual(receipt["status"], "prepared")
        self.assertFalse(receipt["dispatch_allowed"])
        snap = self.ledger.snapshot()
        self.assertEqual(snap["authority_kind"], "offline-synthetic")
        self.assertEqual([w["reserved_total"] for w in snap["windows"]], [4, 4])
        self.assertEqual([w["reserved_worker"] for w in snap["windows"]], [4, 4])
        self.assertEqual(snap["attempts"][0]["branch"], "agents/task-one/attempt-01")
        self.assertTrue(snap["admissions"][0]["used"])
        self.assertEqual(len(snap["audit"]), 1)
        self.assertEqual(len(snap["outbox"]), 1)
        self.assertTrue(snap["outbox"][0]["notification_required"])
        self.ledger._observe_offline_clock(ClockSample("boot", 100, 100))
        self.ledger = Ledger(self.workspace, self.db)
        before = self.db.read_bytes()
        self.assertEqual(self.ledger.prepare(i, "grant-one"), {**receipt, "status": "duplicate"})
        self.assertEqual(before, self.db.read_bytes())
        self.denied(replace(i, payload_digest="e" * 64), exception=LedgerConflict)
        self.denied(i, "different", LedgerConflict)

    def test_worker_reserve_and_manager_cap(self):
        a, b, c, d = intent("a", amount=8), intent("b", amount=1), intent("c", amount=2, role="project-manager"), intent("d", amount=1, role="general-manager")
        self.seed(*(admission(i) for i in (a, b, c, d)))
        self.ledger.prepare(a, "grant-a")
        self.denied(b)
        self.ledger.prepare(c, "grant-c")
        self.denied(d)
        self.assertEqual([w["reserved_total"] for w in self.ledger.snapshot()["windows"]], [10, 10])

    def test_zero_and_active_task(self):
        a = intent("a", amount=0)
        b = replace(intent("b", amount=0), task_id=a.task_id)
        self.seed(admission(a), admission(b), limits=windows(0, 0))
        self.ledger.prepare(a, "grant-a")
        self.assertEqual([w["reserved_total"] for w in self.ledger.snapshot()["windows"]], [0, 0])
        self.denied(b, exception=LedgerConflict)

    def test_seed_invalid_atomic_and_all_windows(self):
        i = intent()
        before = self.ledger.snapshot()
        for bad in (replace(i, operation_id="bad/id"), replace(i, lease_generation=True),
                    replace(i, requirement_revision="old"), replace(i, bounds=(ReservationBound("absent", 0),)),
                    replace(i, bounds=(ReservationBound("daily", 0), ReservationBound("daily", 0))),
                    replace(i, bounds=[ReservationBound("weekly", 0)])):
            with self.assertRaises(LedgerRejected):
                self.seed(admission(bad))
            self.assertEqual(self.ledger.snapshot(), before)
        with self.assertRaises(LedgerRejected):
            self.seed(admission(i), limits=(windows()[0], windows()[0]))
        with self.assertRaises(LedgerRejected):
            self.seed(admission(i), limits=(windows()[0], replace(windows()[1], pool_id="other")))
        partial = replace(i, bounds=(ReservationBound("daily", 1),))
        self.seed(admission(partial))
        self.denied(partial)

    def test_expired_revoked_generation_epoch_and_lock(self):
        cases = (admission(intent("a"), expires_utc_ns=10), admission(intent("b"), expires_boottime_ns=10),
                 admission(intent("c"), revoked=True), admission(intent("d"), current_generation=2),
                 admission(replace(intent("e"), security_epoch=2)), admission(intent("f"), boot_id="different"))
        self.seed(*cases)
        for a in cases:
            self.denied(a.intent)

    def test_lock_denies(self):
        i = intent()
        self.seed(admission(i), locked=True)
        self.denied(i)

    def test_clock_latch_persists(self):
        i = intent()
        self.seed(admission(i))
        self.ledger._observe_offline_clock(ClockSample("boot", 15, 15))
        self.ledger._observe_offline_clock(ClockSample("boot", 14, 16))
        self.ledger = Ledger(self.workspace, self.db)
        self.ledger._observe_offline_clock(ClockSample("boot", 16, 16))
        self.assertEqual(self.ledger.snapshot()["clock"], {"boot_id": "boot", "utc_ns": 15, "boottime_ns": 15, "trusted": False})
        self.denied(i)

    def test_reboot_latches(self):
        i = intent()
        self.seed(admission(i))
        self.ledger._observe_offline_clock(ClockSample("new-boot", 20, 20))
        self.assertFalse(Ledger(self.workspace, self.db).snapshot()["clock"]["trusted"])
        self.denied(i)

    def test_competing_capacity(self):
        a, b = intent("a", amount=8), intent("b", amount=8)
        self.seed(admission(a), admission(b))
        def prepare(i):
            try:
                return self.ledger.prepare(i, "grant-" + i.operation_id)["status"]
            except (LedgerRejected, LedgerStorageError):
                return "denied"
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(pool.map(prepare, (a, b)), ["prepared", "denied"])
        self.assertEqual(len(self.ledger.snapshot()["operations"]), 1)

    def test_rollback_after_reservations(self):
        i = intent()
        self.seed(admission(i))
        connect = sqlite3.connect
        class Failure(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO outbox"):
                    raise sqlite3.OperationalError("synthetic failure")
                return super().execute(sql, parameters)
        def failing(*args, **kwargs):
            return connect(*args, **kwargs, factory=Failure)
        before = self.ledger.snapshot()
        with patch("gam.ledger.sqlite3.connect", failing), self.assertRaises(LedgerStorageError):
            self.ledger.prepare(i, "grant-one")
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(self.ledger.prepare(i, "grant-one")["status"], "prepared")

    def test_durable_write_failure_classification(self):
        i = intent()
        self.seed(admission(i))
        connect = sqlite3.connect
        before = self.ledger.snapshot()
        raw = self.db.read_bytes()
        # Each simulated transport fault happens after earlier mutations.
        # Even an incomplete write that reports no SQL error must roll back.
        for failure in ("exception", "incomplete", "commit"):
            with self.subTest(failure=failure):
                class Failure(sqlite3.Connection):
                    def execute(self, sql, parameters=()):
                        if sql.startswith("INSERT INTO outbox"):
                            if failure == "exception":
                                raise ValueError("synthetic write failure")
                            if failure == "incomplete":
                                return super().execute("SELECT 1")
                        return super().execute(sql, parameters)

                    def commit(self):
                        if failure == "commit":
                            raise ValueError("synthetic commit failure")
                        return super().commit()

                def failing(*args, **kwargs):
                    return connect(*args, **kwargs, factory=Failure)

                with patch("gam.ledger.sqlite3.connect", failing), self.assertRaises(LedgerStorageError):
                    self.ledger.prepare(i, "grant-one")
                self.assertEqual(before, self.ledger.snapshot())
                self.assertEqual(raw, self.db.read_bytes())
        # Malformed and unauthorized requests remain policy denials.
        self.denied(i, "unknown")
        self.denied(replace(i, operation_id="bad/id"))
        self.assertEqual(self.ledger.prepare(i, "grant-one")["status"], "prepared")

    def test_path_and_database_denials(self):
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db, initialize=True)
        self.db.parent.chmod(0o755)
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()
        self.db.parent.chmod(0o700)
        alias = self.db.parent / "alias.db"
        os.link(self.db, alias)
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()
        alias.unlink()
        alias.symlink_to(self.db)
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, alias)
        alias.unlink()
        moved = self.db.parent / "moved.db"
        self.db.rename(moved)
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, moved)
        moved.rename(self.db)
        with sqlite3.connect(self.db) as con:
            con.execute("CREATE TABLE foreign_data (value TEXT)")
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()

    def test_corrupt_numeric_and_enum_state_rejected(self):
        i = intent()
        self.seed(admission(i))
        # Direct SQLite writes simulate corrupted persisted data, not a product API.
        changes = (("UPDATE windows SET spent=-1", "UPDATE windows SET spent=0"),
                   ("UPDATE clock SET trusted=2", "UPDATE clock SET trusted=1"),
                   ("UPDATE security SET locked=3", "UPDATE security SET locked=0"),
                   ("UPDATE admissions SET current_generation=-1", "UPDATE admissions SET current_generation=1"),
                   ("UPDATE windows SET unit='unknown'", "UPDATE windows SET unit='tokens'"))
        for damage, restore in changes:
            with sqlite3.connect(self.db) as con:
                with self.assertRaises(sqlite3.IntegrityError):
                    con.execute(damage)
                con.execute("PRAGMA ignore_check_constraints=ON")
                con.execute(damage)
            before = self.db.read_bytes()
            with self.assertRaises(LedgerRejected):
                self.ledger.prepare(i, "grant-one")
            with self.assertRaises(LedgerRejected):
                Ledger(self.workspace, self.db)
            self.assertEqual(before, self.db.read_bytes())
            with sqlite3.connect(self.db) as con:
                con.execute(restore)

    def test_incomplete_or_inconsistent_operation_rejected(self):
        a, b = intent("a"), intent("b")
        self.seed(admission(a), admission(b))
        self.ledger.prepare(a, "grant-a")
        # A missing child can satisfy the one-way FK; receipt must still fail.
        with sqlite3.connect(self.db) as con:
            row = con.execute("SELECT * FROM reservations WHERE window_id='daily'").fetchone()
            con.execute("DELETE FROM reservations WHERE window_id='daily'")
        before = self.db.read_bytes()
        for i in (a, b):
            with self.assertRaises(LedgerRejected):
                self.ledger.prepare(i, "grant-" + i.operation_id)
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()
        self.assertEqual(before, self.db.read_bytes())
        with sqlite3.connect(self.db) as con:
            con.execute("INSERT INTO reservations VALUES (?,?,?,?,?)", row)
            con.execute("UPDATE operations SET intent_digest=?", ("f" * 64,))
        with self.assertRaises(LedgerRejected):
            self.ledger.prepare(a, "grant-a")
        with sqlite3.connect(self.db) as con:
            import hashlib
            document = con.execute("SELECT intent FROM operations").fetchone()[0]
            con.execute("UPDATE operations SET intent_digest=?", (hashlib.sha256(document.encode()).hexdigest(),))
            con.execute("DELETE FROM outbox")
        with self.assertRaises(LedgerRejected):
            self.ledger.snapshot()

    def test_aggregate_fixture_bound_precedes_serialization(self):
        # Repeated references use little caller memory; aggregate validation
        # must reject before expanding them into thousands of stored documents.
        i = replace(intent(), bounds=tuple(ReservationBound(f"window-{n}", 0) for n in range(2049)))
        a = admission(i)
        before = self.db.read_bytes()
        with patch("gam.ledger._document", side_effect=AssertionError("serialized oversized fixture")):
            with self.assertRaises(LedgerRejected):
                self.seed(a, replace(a, admission_id="other"))
        self.assertEqual(before, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
