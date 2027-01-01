"""Synthetic consent predicate and revocation journal regressions."""

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gam.ledger import (ClockSample, Ledger, LedgerConflict, LedgerRejected, LedgerStorageError,
                        MAX_INT, OfflineCapability, OfflineCheckpointBinding, OfflineConsentDecision,
                        OfflineConsentRequest, OfflineEffect, OfflinePrincipal, OfflineRevocation)
from test_ledger import intent


LAYERS = ("user", "workspace", "project", "task", "provider", "model", "worker", "scope", "lease",
          "data-class", "budget", "operation", "target")


def facts(*, name="a", role="coder", generation=1):
    i = replace(intent(name, role=role), lease_generation=generation)
    p = OfflinePrincipal("principal-" + name, i.project_id, i.task_id, i.attempt_id, i.run_id,
                         i.worker_id, i.actor_id, i.role, "provider", "model")
    effect = OfflineEffect("local-effect", "operation", "target", "resource", "purpose", "internal", "destination", "high", "a" * 64)
    d = OfflineConsentDecision("decision-" + name, "user", p.principal_id, i, effect, "Allowed", "boot", 100, 100,
                               generation, i.security_epoch, LAYERS)
    c = OfflineCapability("cap-" + name, d.decision_id, p.principal_id, i, effect, "boot", 90, 90,
                          generation, i.security_epoch, True, False)
    request = OfflineConsentRequest("request-" + name, p.principal_id, c.capability_id, i, effect, p.provider_id, p.model_id)
    revoke = OfflineRevocation("revoke-" + name, d.decision_id, d.grantor_id, generation, "b" * 64)
    return p, d, c, request, revoke


class ConsentTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.workspace = Path(temp.name) / "workspace"
        self.workspace.mkdir(mode=0o700)
        self.db = self.workspace / "state" / "ledger.db"
        self.ledger = Ledger(self.workspace, self.db, initialize=True)

    def seed(self, *groups, clock=ClockSample("boot", 10, 10), locked=False, extra_revocations=()):
        self.ledger._seed_offline_fixture(clock=clock, windows=(), admissions=(), locked=locked,
                                          principals=tuple(g[0] for g in groups), decisions=tuple(g[1] for g in groups),
                                          capabilities=tuple(g[2] for g in groups),
                                          revocations=tuple(g[4] for g in groups) + extra_revocations)

    def evaluate(self, request, status):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        self.assertEqual(self.ledger.evaluate_offline_consent(request), {"status": status, "request_id": request.request_id, "dispatch_allowed": False})
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def denied(self, callback, exc=LedgerRejected):
        before, raw = self.ledger.snapshot(), self.db.read_bytes()
        with self.assertRaises(exc):
            callback()
        self.assertEqual(before, self.ledger.snapshot())
        self.assertEqual(raw, self.db.read_bytes())

    def test_exact_eligible_readonly_and_scope_denials(self):
        p, d, c, q, r = facts()
        self.seed((p, d, c, q, r))
        self.evaluate(q, "eligible")
        self.evaluate(q, "eligible")
        for field in ("project_id", "task_id", "attempt_id", "run_id", "worker_id", "actor_id", "provider_id"):
            if field == "provider_id":
                changed = replace(q, provider_id="other")
            else:
                changed = replace(q, intent=replace(q.intent, **{field: "other"}))
            self.evaluate(changed, "denied")
        for field in ("target_id", "resource_id", "purpose", "data_class", "destination_id", "operation"):
            self.evaluate(replace(q, effect=replace(q.effect, **{field: "other"})), "denied")
        for changed in (replace(q, principal_id="unknown"), replace(q, capability_id="unknown"),
                        replace(q, model_id="other"), replace(q, effect=replace(q.effect, risk="low")),
                        replace(q, effect=replace(q.effect, impact_digest="c" * 64)),
                        replace(q, intent=replace(q.intent, role="tester"))):
            self.evaluate(changed, "denied")
        for changed in (replace(q, request_id="../bad"), replace(q, intent=replace(q.intent, lease_generation=True)),
                        replace(q, effect=replace(q.effect, target_id="url://bad"))):
            self.denied(lambda: self.ledger.evaluate_offline_consent(changed))

    def test_all_layers_and_identity_flags(self):
        groups = []
        for n, missing in enumerate(LAYERS):
            p, d, c, q, r = facts(name=f"layer-{n}")
            groups.append((p, replace(d, allowed_layers=tuple(x for x in LAYERS if x != missing)), c, q, r))
        for name, change in (("denied", {"decision": "Denied"}), ("pending", {"decision": "Pending"})):
            p, d, c, q, r = facts(name=name)
            groups.append((p, replace(d, **change), c, q, r))
        for name, change in (("delegable", {"delegable": True}), ("reuse", {"single_use": False}),
                             ("wider", {"expires_utc_ns": 101}), ("gen", {"generation": 2}),
                             ("epoch", {"security_epoch": 2}), ("boot", {"boot_id": "other"})):
            p, d, c, q, r = facts(name=name)
            groups.append((p, d, replace(c, **change), q, r))
        groups.append(facts(name="assistant", role="assistant"))
        self.seed(*groups)
        for group in groups:
            self.evaluate(group[3], "denied")

    def test_expiry_and_boot_latch(self):
        group = facts()
        self.seed(group)
        self.evaluate(group[3], "eligible")
        self.ledger._observe_offline_clock(ClockSample("boot", 90, 10))
        self.evaluate(group[3], "denied")
        self.ledger._observe_offline_clock(ClockSample("other", 91, 11))
        self.ledger = Ledger(self.workspace, self.db)
        self.evaluate(group[3], "denied")
        revoked = self.ledger.revoke_offline(group[4])
        self.assertEqual(revoked["generation"], 2)
        self.assertFalse(self.ledger.snapshot()["revocations"][0]["trusted"])

    def test_revoke_locked_saturating_and_replay(self):
        normal, maximum, edge = facts(), facts(name="max", generation=MAX_INT), facts(name="edge", generation=MAX_INT - 1)
        self.seed(normal, maximum, edge, locked=True)
        for group, expected in ((normal, 2), (maximum, MAX_INT), (edge, MAX_INT)):
            self.evaluate(group[3], "denied")
            response = self.ledger.revoke_offline(group[4])
            self.assertEqual(response["generation"], expected)
            self.assertFalse(response["dispatch_allowed"])
            self.ledger = Ledger(self.workspace, self.db)
            raw = self.db.read_bytes()
            self.assertEqual(self.ledger.revoke_offline(group[4]), {**response, "status": "duplicate"})
            self.assertEqual(raw, self.db.read_bytes())
        self.assertTrue(all(row["revoked"] and row["decision"] == "Allowed" for row in self.ledger.snapshot()["decisions"]))

    def test_max_generation_never_eligible(self):
        group = facts(generation=MAX_INT)
        self.seed(group)
        self.evaluate(group[3], "denied")
        self.assertEqual(self.ledger.revoke_offline(group[4])["generation"], MAX_INT)

    def test_forgery_stale_and_sticky_revocation(self):
        p, d, c, q, r = facts()
        wrong = replace(r, command_id="wrong", grantor_id="other")
        stale = replace(r, command_id="stale", expected_generation=0)
        second = replace(r, command_id="second")
        self.seed((p, d, c, q, r), extra_revocations=(wrong, stale, second))
        for bad in (wrong, stale, replace(r, command_id="unknown"), replace(r, evidence_digest="c" * 64)):
            self.denied(lambda: self.ledger.revoke_offline(bad))
        self.ledger.revoke_offline(r)
        self.evaluate(q, "denied")
        for bad in (second, replace(r, evidence_digest="c" * 64)):
            self.denied(lambda: self.ledger.revoke_offline(bad), LedgerConflict)
        snap = self.ledger.snapshot()
        self.assertEqual(len(snap["consent_audit"]), 1)
        self.assertEqual(len(snap["consent_outbox"]), 1)
        self.assertTrue(snap["consent_outbox"][0]["notification_required"])
        self.assertEqual(set(snap["revocation_fixtures"][0]), {"command_id", "digest"})
        self.assertEqual(snap["operations"], [])

    def test_mutation_rollback_and_postcommit_reconciliation(self):
        group = facts()
        self.seed(group)
        connect = sqlite3.connect

        class FailWrite(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql.startswith("INSERT INTO consent_outbox"):
                    raise ValueError("synthetic storage failure")
                return super().execute(sql, parameters)

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=FailWrite)):
            self.denied(lambda: self.ledger.revoke_offline(group[4]), LedgerStorageError)
        self.evaluate(group[3], "eligible")

        class AfterCommit(sqlite3.Connection):
            def commit(self):
                super().commit()
                raise OSError("synthetic lost response")

        with patch("gam.ledger.sqlite3.connect", lambda *a, **kw: connect(*a, **kw, factory=AfterCommit)):
            with self.assertRaises(LedgerStorageError):
                self.ledger.revoke_offline(group[4])
        self.ledger = Ledger(self.workspace, self.db)
        self.assertEqual(self.ledger.revoke_offline(group[4])["status"], "duplicate")
        self.evaluate(group[3], "denied")

    def test_checkpoint_divergence_and_missing_revocation_marker(self):
        group = facts()
        self.seed(group)
        directory = self.workspace / "checkpoint"
        directory.mkdir(mode=0o700)
        path = directory / "backup.db"
        binding = OfflineCheckpointBinding("a" * 40, "b" * 64, "2027-01-02.1", "2027-01-02.1", "p", "c")
        manifest = self.ledger.create_offline_checkpoint(path, "checkpoint", binding)
        self.ledger.revoke_offline(group[4])
        self.assertEqual(self.ledger.verify_offline_checkpoint(path, manifest)["blockers"], ["live-state-diverged"])
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("UPDATE decisions SET current_generation=1,revoked=0,revocation_id=NULL")
        raw = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.ledger.evaluate_offline_consent(group[3])
        with self.assertRaises(LedgerRejected):
            Ledger(self.workspace, self.db)
        self.assertEqual(raw, self.db.read_bytes())

    def test_old_v3_denied_and_malformed_seed_atomic(self):
        p, d, c, q, r = facts()
        before = self.db.read_bytes()
        with self.assertRaises(LedgerRejected):
            self.seed((p, replace(d, allowed_layers=LAYERS + ("user",)), c, q, r))
        self.assertEqual(before, self.db.read_bytes())
        with closing(sqlite3.connect(self.db)) as con, con:
            con.execute("PRAGMA user_version=3")
        before = self.db.read_bytes()
        with patch("gam.ledger.sqlite3.connect", side_effect=AssertionError("old version opened")):
            with self.assertRaises(LedgerRejected):
                Ledger(self.workspace, self.db)
        self.assertEqual(before, self.db.read_bytes())


if __name__ == "__main__":
    unittest.main()
