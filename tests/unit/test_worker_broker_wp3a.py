"""Offline worker declarations and whole-frame synthetic broker tests."""

from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        OfflineBrokerFrameFixture, OfflineBrokerMessage, OfflineCheckpointBinding,
                        OfflineWorkerBinding, OfflineWorkerSpec, encode_offline_broker_frame)
from test_ledger_wp2b import base, CLOCK, NOW
from test_ledger_wp2c1 import broker_facts


class WorkerTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)
        self.ws, self.obs, self.policy = base()
        p, d, cap, revoke, req = broker_facts(self.ws)
        effect = replace(req.consent_request.effect, channel="information", operation="read-fixture")
        d, cap = replace(d, effect=effect), replace(cap, effect=effect)
        req = replace(req, consent_request=replace(req.consent_request, effect=effect))
        self.group = p, d, cap, revoke, req
        self.spec = OfflineWorkerSpec("spec", "a" * 64, req.consent_request.intent.candidate_commit,
                                      "b" * 64, "c" * 64, 500, 64 * 1024**2, 16, 1024**2, 64,
                                      1000, 500, 4096, 4096, 8192, 8192, 1)
        self.binding = OfflineWorkerBinding("binding", "spec", req.broker_request_id,
                                            req.consent_request.intent.operation_id, "claim", "synthetic-ownership")
        self.message = OfflineBrokerMessage("frame-request", effect, req.consent_request.intent.payload_digest)
        self.text = "SYNTHETIC_RESPONSE_CANARY"
        self.fixture = OfflineBrokerFrameFixture(self.binding.binding_id, self.message, self.text, hashlib.sha256(self.text.encode()).hexdigest())

    def seed(self, *, extra_bindings=(), frames=None):
        p, d, cap, revoke, req = self.group
        self.ledger._seed_offline_fixture(clock=CLOCK, windows=self.ws, admissions=(), principals=(p,), decisions=(d,),
                                          capabilities=(cap,), revocations=(revoke,), quota_policies=(self.policy,), quota_observations=self.obs,
                                          quota_requests=(req.quota_request,), broker_requests=(req,), worker_specs=(self.spec,),
                                          worker_bindings=(self.binding, *extra_bindings), broker_frames=(self.fixture,) if frames is None else frames)

    def claim(self):
        self.assertEqual(self.ledger.prepare_broker_offline(self.group[4])["status"], "prepared")
        self.assertEqual(self.ledger.claim_broker_offline(self.group[4], "claim")["status"], "claimed")

    def bound(self):
        self.seed()
        self.claim()
        result = self.ledger.open_offline_worker(self.binding)
        self.assertEqual(result["status"], "bound")
        return result["session_id"]

    def denied(self, callback, exception=LedgerRejected):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exception):
            callback()
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_exact_response_and_no_raw_history_or_replay_bytes(self):
        sid = self.bound()
        frame = encode_offline_broker_frame(self.message)
        before = self.ledger.snapshot()["reservations"]
        result = self.ledger.exchange_offline_broker_frame(sid, frame)
        self.assertEqual(result["status"], "prepared")
        self.assertEqual(result["delivery"], "unknown")
        self.assertEqual(result["response"], self.text.encode())
        self.assertFalse(result["dispatch_allowed"])
        snap = self.ledger.snapshot()
        self.assertEqual(snap["reservations"], before)
        self.assertTrue(snap["worker_sessions"][0]["closed"])
        self.assertFalse(snap["worker_sessions"][0]["actual_runtime_verified"])
        self.assertFalse(snap["worker_sessions"][0]["actual_ownership"]["verified"])
        self.assertNotIn(self.text, json.dumps(snap))
        self.assertEqual(snap["broker_frame_decisions"][0]["response_digest"], self.fixture.response_digest)
        self.assertEqual({r["event"]["event_type"] for r in snap["worker_outbox"]}, {"worker.bound", "broker.response-prepared"})
        self.ledger.revoke_offline(self.group[3])
        self.ledger = Ledger(self.workspace, self.db)
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.exchange_offline_broker_frame(sid, frame), {**result, "status": "duplicate", "response": None})
        self.assertEqual(raw, self.db.read_bytes())
        self.denied(lambda: self.ledger.exchange_offline_broker_frame(sid, frame + b"x"), LedgerConflict)

    def test_unclaimed_and_mismatched_binding_no_writes(self):
        self.seed()
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "denied")
        self.assertEqual(raw, self.db.read_bytes())
        self.claim()
        self.ledger.revoke_offline(self.group[3])
        raw = self.db.read_bytes()
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "denied")
        self.assertEqual(self.ledger.open_offline_worker(replace(self.binding, ownership_token="different"))["status"], "denied")
        self.assertEqual(raw, self.db.read_bytes())

    def test_spec_commit_must_match_and_token_unique(self):
        other = replace(self.binding, binding_id="other", operation_id="other", ownership_token=self.binding.ownership_token)
        self.denied(lambda: self.seed(extra_bindings=(other,)))
        self.spec = replace(self.spec, candidate_commit="d" * 40)
        self.seed()
        self.claim()
        self.assertEqual(self.ledger.open_offline_worker(self.binding)["status"], "denied")

    def test_malformed_canary_closes_and_no_raw_echo(self):
        sid = self.bound()
        self.denied(lambda: self.ledger.exchange_offline_broker_frame(sid, bytearray(b"x")))
        malformed = b"\0\0\0\x0eRAW_CANARY_XYZ"
        result = self.ledger.exchange_offline_broker_frame(sid, malformed)
        self.assertEqual(result["reason"], "invalid-frame")
        self.assertIsNone(result["request_id"])
        self.assertIsNone(result["response"])
        self.assertNotIn("RAW_CANARY_XYZ", json.dumps(self.ledger.snapshot()))
        self.assertEqual(self.ledger.exchange_offline_broker_frame(sid, malformed), {**result, "status": "duplicate"})

    def test_oversize_never_hashes_and_no_replay(self):
        self.spec = replace(self.spec, max_frame_bytes=16)
        sid = self.bound()
        frame = b"x" * 17
        sha = hashlib.sha256
        def checked(data=b"", **kwargs):
            if data is frame:
                raise AssertionError("oversized frame hashed")
            return sha(data, **kwargs)
        with patch("gam.ledger.hashlib.sha256", checked):
            result = self.ledger.exchange_offline_broker_frame(sid, frame)
        self.assertEqual(result["reason"], "limit-exceeded")
        self.assertIsNone(self.ledger.snapshot()["broker_frame_decisions"][0]["frame_digest"])
        self.denied(lambda: self.ledger.exchange_offline_broker_frame(sid, frame), LedgerConflict)

    def test_identity_mismatch_retains_typed_request_id(self):
        sid = self.bound()
        message = replace(self.message, effect=replace(self.message.effect, target_id="different"))
        result = self.ledger.exchange_offline_broker_frame(sid, encode_offline_broker_frame(message))
        self.assertEqual(result["reason"], "identity-denied")
        self.assertEqual(result["request_id"], message.request_id)
        self.assertIsNone(result["response"])

    def test_response_limit_and_idle_equality(self):
        self.spec = replace(self.spec, max_response_bytes=4)
        sid = self.bound()
        result = self.ledger.exchange_offline_broker_frame(sid, encode_offline_broker_frame(self.message))
        self.assertEqual(result["reason"], "limit-exceeded")
        self.assertEqual(result["request_id"], self.message.request_id)

    def test_elapsed_idle_equality_preparse(self):
        self.spec = replace(self.spec, idle_ns=5)
        sid = self.bound()
        self.ledger._observe_offline_clock(ClockSample("boot", NOW + 5, CLOCK.boottime_ns + 5))
        result = self.ledger.exchange_offline_broker_frame(sid, encode_offline_broker_frame(self.message))
        self.assertEqual(result["reason"], "limit-exceeded")
        self.assertIsNone(result["request_id"])

    def test_postcommit_loss_and_precommit_rollback(self):
        sid = self.bound()
        frame = encode_offline_broker_frame(self.message)
        connect = sqlite3.connect
        class Failure(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO broker_frame_decisions"):
                    return super().execute("SELECT 1")
                return super().execute(sql, parameters)
        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=Failure)):
            self.denied(lambda: self.ledger.exchange_offline_broker_frame(sid, frame), LedgerStorageError)

        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")
        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.exchange_offline_broker_frame(sid, frame)
        self.ledger = Ledger(self.workspace, self.db)
        replay = self.ledger.exchange_offline_broker_frame(sid, frame)
        self.assertEqual(replay["status"], "duplicate")
        self.assertIsNone(replay["response"])
        self.assertEqual(replay["delivery"], "unknown")

    def test_checkpoint_and_corrupt_closed_marker(self):
        sid = self.bound()
        directory = self.workspace / "checkpoints"
        directory.mkdir(mode=0o700)
        path = directory / "worker.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.ledger.exchange_offline_broker_frame(sid, encode_offline_broker_frame(self.message))
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["live-state-diverged", "unsettled-operation"])
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE worker_sessions SET closed=0")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.exchange_offline_broker_frame(sid, encode_offline_broker_frame(self.message))
        self.assertEqual(raw, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
