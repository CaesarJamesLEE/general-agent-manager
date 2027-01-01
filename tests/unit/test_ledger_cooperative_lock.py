"""Cooperative live-ledger locking tests on private synthetic SQLite files."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
import fcntl
import multiprocessing
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import patch

from gam.ledger import Ledger, LedgerConflict, LedgerRejected, LedgerStorageError, OfflineCheckpointBinding
from test_ledger_wp2b import base, CLOCK
from test_ledger_wp2c1 import broker_facts


def _process_prepare(workspace, db, req, entered, release, results):
    """Spawned worker, optionally pause after a real SQLite journal write."""
    try:
        if release is None:
            entered.set()
        ledger = Ledger(workspace, db)
        if release is None:
            result = ledger.prepare_broker_offline(req)["status"]
        else:
            connect = sqlite3.connect
            class Pause(sqlite3.Connection):
                def execute(self, sql, parameters=()):
                    cursor = super().execute(sql, parameters)
                    if sql.startswith("INSERT INTO broker_audit"):
                        entered.set()
                        if not release.wait(3):
                            raise RuntimeError("synthetic barrier timeout")
                    return cursor
            with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Pause)):
                result = ledger.prepare_broker_offline(req)["status"]
        results.put(result)
    except (LedgerConflict, LedgerRejected, LedgerStorageError) as exc:
        results.put(type(exc).__name__)
    except Exception:
        results.put("unexpected")


def _hold_flock(db, entered, release):
    fd = os.open(db, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        entered.set()
        release.wait(8)
    finally:
        os.close(fd)


class CooperativeLockTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)
        ws, obs, policy = base()
        p, d, c, r, self.req = broker_facts(ws)
        self.other = replace(self.req, broker_request_id="competitor")
        self.ledger._seed_offline_fixture(clock=CLOCK, windows=ws, admissions=(), principals=(p,), decisions=(d,),
                                          capabilities=(c,), revocations=(r,), quota_policies=(policy,), quota_observations=obs,
                                          quota_requests=(self.req.quota_request,), broker_requests=(self.req, self.other))

    def _thread_overlap(self, second):
        entered, release, racing = threading.Event(), threading.Event(), threading.Event()
        connect = sqlite3.connect

        class Pause(sqlite3.Connection):
            def execute(inner, sql, parameters=()):
                cursor = super().execute(sql, parameters)
                if sql.startswith("INSERT INTO broker_audit") and not entered.is_set():
                    entered.set()
                    if not release.wait(3):
                        raise RuntimeError("synthetic barrier timeout")
                return cursor

        def participant():
            racing.set()
            return second()

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Pause)):
            with ThreadPoolExecutor(max_workers=2) as pool:
                first = pool.submit(self.ledger.prepare_broker_offline, self.req)
                try:
                    self.assertTrue(entered.wait(2))
                    self.assertTrue(Path(str(self.db) + "-journal").exists())
                    later = pool.submit(participant)
                    self.assertTrue(racing.wait(2))
                    time.sleep(0.05)
                    self.assertFalse(later.done())
                finally:
                    release.set()
                self.assertEqual(first.result(timeout=5)["status"], "prepared")
                return later.result(timeout=5)

    def test_thread_overlap_exact_replay(self):
        result = self._thread_overlap(lambda: self.ledger.prepare_broker_offline(self.req))
        self.assertEqual(result["status"], "duplicate")
        self.assertEqual(len(self.ledger.snapshot()["operations"]), 1)
        self.assertFalse(Path(str(self.db) + "-journal").exists())

    def test_thread_overlap_competing_request(self):
        with self.assertRaises(LedgerConflict):
            self._thread_overlap(lambda: self.ledger.prepare_broker_offline(self.other))
        self.assertEqual(len(self.ledger.snapshot()["broker_decisions"]), 1)

    def test_spawned_process_overlap(self):
        ctx = multiprocessing.get_context("spawn")
        entered, release, racing = ctx.Event(), ctx.Event(), ctx.Event()
        results = ctx.Queue()
        first = ctx.Process(target=_process_prepare, args=(self.workspace, self.db, self.req, entered, release, results))
        second = ctx.Process(target=_process_prepare, args=(self.workspace, self.db, self.other, racing, None, results))
        first.start()
        try:
            self.assertTrue(entered.wait(3))
            self.assertTrue(Path(str(self.db) + "-journal").exists())
            second.start()
            # The second constructor/transaction must not reject the live
            # journal while the first process holds the cooperative flock.
            self.assertTrue(racing.wait(2))
            time.sleep(0.05)
            self.assertTrue(second.is_alive())
            release.set()
            self.assertCountEqual([results.get(timeout=5), results.get(timeout=5)], ["prepared", "LedgerConflict"])
        finally:
            release.set()
            for process in (first, second):
                if process.pid is not None:
                    process.join(timeout=5)
                    if process.is_alive():
                        process.terminate()
                        process.join()
            results.close()
            results.join_thread()
        self.assertEqual(len(self.ledger.snapshot()["operations"]), 1)

    def test_external_flock_timeout_typed_storage_failure(self):
        ctx = multiprocessing.get_context("spawn")
        entered, release = ctx.Event(), ctx.Event()
        holder = ctx.Process(target=_hold_flock, args=(self.db, entered, release))
        raw = self.db.read_bytes()
        holder.start()
        try:
            self.assertTrue(entered.wait(3))
            started = time.monotonic()
            # Short test-owned deadline, same bounded lock loop; production
            # remains five seconds and independent tests exercise that bound.
            with patch("gam.ledger._LIVE_TIMEOUT", 0.2), self.assertRaises(LedgerStorageError):
                self.ledger.snapshot()
            self.assertGreaterEqual(time.monotonic() - started, 0.15)
            self.assertLess(time.monotonic() - started, 2)
        finally:
            release.set()
            holder.join(timeout=3)
            if holder.is_alive():
                holder.terminate()
                holder.join()
        self.assertEqual(raw, self.db.read_bytes())

    def test_sidecar_safety_never_opens_sqlite(self):
        raw = self.db.read_bytes()
        for suffix in ("-journal", "-wal", "-shm"):
            side = Path(str(self.db) + suffix)
            for kind in ("plain", "symlink", "hardlink"):
                with self.subTest(suffix=suffix, kind=kind):
                    if kind == "plain":
                        side.write_bytes(b"arbitrary")
                        side.chmod(0o600)
                    elif kind == "symlink":
                        side.symlink_to(self.db)
                    else:
                        os.link(self.db, side)
                    with patch("gam.ledger.sqlite3.connect", side_effect=AssertionError("unsafe SQLite open")):
                        with self.assertRaises(LedgerRejected):
                            self.ledger.snapshot()
                    self.assertTrue(side.exists())
                    side.unlink()
                    self.assertEqual(raw, self.db.read_bytes())

    def test_fresh_database_refuses_preexisting_sidecar_without_creation(self):
        parent = self.workspace / "fresh-state"
        parent.mkdir(mode=0o700)
        fresh = parent / "ledger.db"
        canary = parent / "canary"
        canary.write_bytes(b"preserve this file")
        for suffix in ("-journal", "-wal", "-shm"):
            side = Path(str(fresh) + suffix)
            for kind in ("plain", "symlink"):
                with self.subTest(suffix=suffix, kind=kind):
                    if kind == "plain":
                        side.write_bytes(b"arbitrary sidecar")
                        side.chmod(0o600)
                    else:
                        side.symlink_to(canary)
                    before = side.lstat()
                    with patch("gam.ledger.sqlite3.connect", side_effect=AssertionError("unsafe SQLite open")):
                        with self.assertRaises(LedgerRejected):
                            Ledger(self.workspace, fresh, initialize=True)
                    self.assertFalse(fresh.exists())
                    self.assertEqual(side.lstat(), before)
                    if kind == "plain":
                        self.assertEqual(side.read_bytes(), b"arbitrary sidecar")
                    else:
                        self.assertEqual(side.readlink(), canary)
                    self.assertEqual(canary.read_bytes(), b"preserve this file")
                    side.unlink()

    def test_checkpoint_waits_for_writer_and_remains_readonly(self):
        directory = self.workspace / "checkpoints"
        directory.mkdir(mode=0o700)
        path = directory / "backup.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self._thread_overlap(lambda: self.ledger.create_offline_checkpoint(path, "checkpoint", binding))
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["unsettled-operation"])
        self.assertEqual(self.ledger.evaluate_offline_consent(self.req.consent_request)["status"], "eligible")
        self.assertEqual(raw, self.db.read_bytes())
        self.assertFalse(Path(str(self.db) + "-journal").exists())

    def test_constructor_no_overwrite_or_old_schema_open(self):
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db, initialize=True)
        self.assertEqual(raw, self.db.read_bytes())
        self.assertEqual(Ledger(self.workspace, self.db).snapshot(), self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("PRAGMA user_version=6")
        raw = self.db.read_bytes()
        with patch("gam.ledger.sqlite3.connect", side_effect=AssertionError("old schema opened")):
            with self.assertRaises(LedgerRejected):
                Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
