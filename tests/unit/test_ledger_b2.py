"""Offline SQLite checkpoint artifact tests; never restore or touch user data."""

from contextlib import closing
from dataclasses import replace
import hashlib
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        OfflineCheckpointBinding)
from test_ledger import admission, intent, windows
from test_ledger_b1b import measurement, terminal


class CheckpointTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)
        self.parent = self.workspace / "checkpoints"
        self.parent.mkdir(mode=0o700)
        self.backup = self.parent / "backup.db"
        self.binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "policy", "consent")

    def create(self, path=None, name="checkpoint"):
        return self.ledger.create_offline_checkpoint(path or self.backup, name, self.binding)

    def verify(self, manifest, path=None):
        return self.ledger.verify_offline_checkpoint(path or self.backup, manifest)

    def seed(self, *, measured=False, overrun=False, locked=False):
        i = intent("a")
        r = terminal(i, "result")
        s = measurement(i, r, "measure", (5, 1) if overrun else (2, 1))
        self.ledger._seed_offline_fixture(clock=ClockSample("boot", 10, 10), windows=windows(),
                                          admissions=(admission(i),), receipts=(r,), settlements=(s,), locked=locked)
        if not locked:
            p = self.ledger.prepare(i, "grant-a")
            if measured:
                self.ledger.claim_offline("a", "claim")
                self.ledger.record_offline_receipt(r)
                self.ledger.settle_offline(s)
            return p

    def assert_unchanged(self, before):
        self.assertEqual(self.db.read_bytes(), before)
        for suffix in ("-wal", "-shm", "-journal"):
            self.assertFalse(Path(str(self.db) + suffix).exists())

    def test_real_backup_empty_and_metadata_binding(self):
        before = self.db.read_bytes()
        manifest = self.create()
        self.assertEqual(manifest.backup_sha256, hashlib.sha256(self.backup.read_bytes()).hexdigest())
        self.assertEqual(manifest.size_bytes, self.backup.stat().st_size)
        self.assertEqual(self.verify(manifest), {"checkpoint_id": "checkpoint", "backup_valid": True, "live_matches": True,
                                                "status": "verified", "blockers": [], "recovery_allowed": False, "dispatch_allowed": False})
        other = self.create(self.parent / "other.db", "other")
        self.assertEqual(other.state_sha256, manifest.state_sha256)
        self.assertNotEqual(other.backup_sha256, manifest.backup_sha256)
        with closing(sqlite3.connect(self.backup.as_uri() + "?mode=ro", uri=True)) as con:
            self.assertEqual(con.execute("SELECT workspace,db_path FROM scope").fetchone(), (str(self.workspace), str(self.db)))
            self.assertEqual(con.execute("SELECT COUNT(*) FROM checkpoint_metadata").fetchone(), (1,))
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.backup)
        for changed in (replace(manifest, checkpoint_id="other"), replace(manifest, binding=replace(self.binding, commit="c" * 40)),
                        replace(manifest, size_bytes=True), replace(manifest, schema_version=2), replace(manifest, source_db_path=str(self.backup))):
            with self.assertRaises(LedgerRejected):
                self.verify(changed)
        self.assert_unchanged(before)

    def test_normal_settled_pending_notification_and_live_divergence(self):
        p = self.seed(measured=True)
        before = self.db.read_bytes()
        manifest = self.create()
        self.assertEqual(self.verify(manifest)["status"], "verified")
        self.assert_unchanged(before)
        self.ledger.ack_offline_outbox(p["outbox_ids"][0], "ack")
        changed = self.db.read_bytes()
        report = self.verify(manifest)
        self.assertEqual(report["blockers"], ["live-state-diverged"])
        self.assertFalse(report["live_matches"])
        self.assert_unchanged(changed)

    def test_unsettled_and_clock_latch(self):
        self.seed()
        self.ledger.claim_offline("a", "claim")
        self.ledger._observe_offline_clock(ClockSample("boot", 9, 11))
        manifest = self.create()
        self.assertEqual(self.verify(manifest)["blockers"], ["clock-untrusted", "unsettled-operation"])

    def test_locked_and_overrun_blockers(self):
        self.seed(locked=True)
        manifest = self.create()
        self.assertEqual(self.verify(manifest)["blockers"], ["security-locked"])

    def test_overrun_holds_and_no_recovery(self):
        self.seed(measured=True, overrun=True)
        manifest = self.create()
        self.assertEqual(self.verify(manifest)["blockers"], ["pool-overrun", "unsettled-operation"])

    def test_existing_and_unsafe_paths(self):
        existing = self.parent / "existing.db"
        existing.write_bytes(b"not a database")
        existing.chmod(0o600)
        with self.assertRaises(LedgerConflict):
            self.create(existing)
        self.assertEqual(existing.read_bytes(), b"not a database")
        alias = self.parent / "alias.db"
        alias.symlink_to(existing)
        with self.assertRaises(LedgerRejected):
            self.create(alias)
        alias.unlink()
        os.link(existing, alias)
        with self.assertRaises(LedgerRejected):
            self.create(alias)
        alias.unlink()
        for unsafe in (self.workspace / "root.db", self.db.parent / "forbidden.db", self.parent / "missing" / "backup.db",
                       self.parent / ".." / "backup.db", self.parent / "a-wal"):
            with self.assertRaises(LedgerRejected):
                self.create(unsafe)
        self.parent.chmod(0o755)
        with self.assertRaises(LedgerRejected):
            self.create()
        self.parent.chmod(0o700)
        self.assertFalse(self.backup.exists())

    def test_moved_corrupt_and_modified_manifest(self):
        manifest = self.create()
        moved = self.parent / "moved.db"
        self.backup.rename(moved)
        with self.assertRaises(LedgerRejected):
            self.verify(replace(manifest, backup_path=str(moved)), moved)
        moved.rename(self.backup)
        with closing(sqlite3.connect(self.backup)) as con, con:
            con.execute("UPDATE checkpoint_metadata SET document='{}'")
        with self.assertRaises(LedgerRejected):
            self.verify(manifest)
        rewritten = replace(manifest, backup_sha256=hashlib.sha256(self.backup.read_bytes()).hexdigest(), size_bytes=self.backup.stat().st_size)
        with self.assertRaises(LedgerRejected):
            self.verify(rewritten)

    def test_backup_failure_race_and_postpublish_preservation(self):
        before = self.db.read_bytes()
        connect = sqlite3.connect
        class FailedBackup(sqlite3.Connection):
            def backup(self, *args, **kwargs):
                raise OSError("synthetic failure")

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=FailedBackup)):
            with self.assertRaises(LedgerStorageError):
                self.create()
        self.assertEqual(list(self.parent.iterdir()), [])
        def race(_src, dst, **kwargs):
            with os.fdopen(os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
                stream.write(b"race winner")
            raise FileExistsError("synthetic race")

        with patch("gam.ledger.os.link", race), self.assertRaises(LedgerConflict):
            self.create()
        self.assertEqual(self.backup.read_bytes(), b"race winner")
        self.backup.unlink()
        fsync = os.fsync
        def fail_parent(fd):
            import stat
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                raise OSError("synthetic lost publication response")
            return fsync(fd)

        with patch("gam.ledger.os.fsync", fail_parent), self.assertRaises(LedgerStorageError):
            self.create()
        self.assertTrue(self.backup.is_file())
        artifact = self.backup.read_bytes()
        with self.assertRaises(LedgerConflict):
            self.create()
        self.assertEqual(self.backup.read_bytes(), artifact)
        self.assertEqual(list(self.parent.iterdir()), [self.backup])
        self.assert_unchanged(before)


if __name__ == "__main__":
    unittest.main()
