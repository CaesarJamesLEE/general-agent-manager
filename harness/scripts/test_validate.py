"""Offline regression tests. Only temporary copies of public inputs are edited."""

import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import validate


class HarnessCase(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        for name, text in validate.load_files(validate.ROOT).items():
            target = self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(text.encode("utf-8"))

    def edit(self, name, original, replacement):
        path = self.root / "harness" / name
        content = path.read_text(encoding="utf-8")
        self.assertIn(original, content)
        path.write_text(content.replace(original, replacement, 1), encoding="utf-8", newline="\n")

    def reject(self, name, original, replacement, reason):
        self.edit(name, original, replacement)
        with self.assertRaisesRegex(validate.Invalid, reason):
            validate.validate(self.root)

    def run_cli(self):
        script = self.root / "harness/scripts/validate.py"
        return subprocess.run(
            [sys.executable, "-I", "-B", str(script)],
            capture_output=True, text=True, timeout=10, check=False,
        )


class HarnessTests(HarnessCase):
    def test_repeated_cli_is_deterministic_and_read_only(self):
        before = validate.load_files(self.root)
        first = self.run_cli()
        second = self.run_cli()
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(first.stdout, second.stdout)
        self.assertIn("82 product criteria", first.stdout)
        self.assertIn("47 original + 35 supplemental", first.stdout)
        self.assertIn("10 harness gates", first.stdout)
        self.assertEqual(before, validate.load_files(self.root))

    def test_duplicate_product_id_fails_cli(self):
        self.edit("specs/acceptance.csv", "V00-02", "V00-01")
        result = self.run_cli()
        self.assertEqual(result.returncode, 1)
        self.assertIn("duplicate ID V00-01", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_incomplete_product_id_set(self):
        self.reject("specs/acceptance.csv", "V00-47", "V00-48", "product IDs")

    def test_weakened_criterion(self):
        self.reject("specs/acceptance.csv", ",true,", ",false,", "mandatory")

    def test_premature_product_status(self):
        self.reject("specs/acceptance.csv", ",not_run", ",passed", "status")

    def test_changed_criterion_with_same_id(self):
        self.reject("specs/acceptance.csv", "Git repository", "directory", "acceptance_sha256")

    def test_malformed_csv(self):
        self.reject("specs/acceptance.csv", "V00-34,", 'V00-34,"', "invalid CSV")

    def test_duplicate_harness_gate(self):
        self.reject("gates/index.toml", "H00-10", "H00-01", "duplicate ID")

    def test_premature_harness_status(self):
        self.reject("gates/index.toml", 'status = "not_run"', 'status = "passed"', "status")

    def test_missing_required_file(self):
        (self.root / "harness/roles/reviewer.md").unlink()
        with self.assertRaisesRegex(validate.Invalid, "reviewer.md: missing"):
            validate.validate(self.root)

    def test_broken_markdown_link(self):
        self.reject("index.md", "roles/tester.md", "roles/missing.md", "unresolved reference")

    def test_escaping_gate_reference(self):
        self.reject("gates/index.toml", "../AGENTS.md", "../../AGENTS.md", "unresolved reference")

    def test_invalid_toml(self):
        self.reject("policies/context.toml", "required = [", "required = [[", "invalid TOML")

    def test_boolean_is_not_schema_version(self):
        self.reject("skills/lock.toml", "schema_version = 1", "schema_version = true", "schema_version")

    def test_revision_mismatch(self):
        self.reject("gates/index.toml", validate.BASELINE_REVISION, "2000-01-01", "spec_revision")

    def test_no_implicit_authorization(self):
        self.reject("harness.toml", "implementation_authorized = false",
                    "implementation_authorized = true", "implementation_authorized")

    def test_unauthorized_assistant_event(self):
        self.reject("policies/permissions.toml", "requirements.changed", "run.started", "manager_events")

    def test_invalid_reserve_ratio(self):
        self.reject("policies/budgets.toml", "reserve_ratio = 0.25", "reserve_ratio = 1.25", "ratio")

    def test_paid_api_disabled(self):
        self.reject("policies/budgets.toml", "allow_extra_paid_api = false",
                    "allow_extra_paid_api = true", "allow_extra_paid_api")

    def test_duplicate_step(self):
        self.reject("workflows/ci.toml", 'id = "suites"', 'id = "candidate"', "duplicate ID")

    def test_unknown_role(self):
        self.reject("workflows/research.toml", 'role = "researcher"', 'role = "unknown"', "role")

    def test_unknown_dependency(self):
        self.reject("workflows/ci.toml", 'needs = ["candidate"]', 'needs = ["unknown"]', "dependency")

    def test_dependency_cycle(self):
        self.reject("workflows/development.toml", "needs = []", 'needs = ["M7"]', "cycle")

    def test_removed_prerequisite(self):
        self.reject("workflows/development.toml", '["M1", "M2b", "M4"]', '["M1", "M2b"]', "prerequisites")

    def test_invalid_fixture_reference(self):
        self.reject("fixtures/handoff.toml", 'payload_ref = "handoff"', 'payload_ref = "missing"', "payload_ref")

    def test_mismatched_handoff_identity(self):
        self.reject("fixtures/handoff.toml", "run-001", "run-002", "run_id")

    def test_invalid_event_sequence(self):
        self.reject("fixtures/handoff.toml", "sequence = 1", "sequence = true", "sequence")

    def test_invalid_event_time(self):
        self.reject("fixtures/handoff.toml", "T00:00:00Z", "T26:00:00Z", "UTC timestamp")

    def test_assistant_cannot_send_handoff_to_manager(self):
        self.reject("fixtures/handoff.toml", 'from_role = "tester"', 'from_role = "assistant"', "from_role")

    def test_missing_handoff_field(self):
        self.reject("fixtures/handoff.toml", "blocker =", "other =", "invalid fields")

    def test_manager_adapter_not_enabled(self):
        self.reject("policies/models.toml", "native_external_agent_adapter = false",
                    "native_external_agent_adapter = true", "native_external_agent_adapter")

    def test_manager_cannot_bypass_policy(self):
        self.reject("policies/permissions.toml", "enforce_core_policy = true",
                    "enforce_core_policy = false", "enforce_core_policy")

    def test_manager_stale_lease_denied(self):
        self.reject("policies/permissions.toml", 'stale_lease_action = "deny"',
                    'stale_lease_action = "allow"', "stale_lease_action")

    def test_no_automatic_dot_schedule(self):
        self.reject("policies/permissions.toml", "background_schedule_authorized = false",
                    "background_schedule_authorized = true", "background_schedule_authorized")

    def test_unknown_dot_usage_not_fabricated(self):
        self.reject("policies/models.toml", 'unknown_usage = "unknown"',
                    'unknown_usage = "unlimited"', "unknown_usage")

    def test_p0_security_not_deferred(self):
        self.reject("policies/testing.toml", "security_controls_with_feature = true",
                    "security_controls_with_feature = false", "security_controls_with_feature")

    def test_p0_threat_model_before_code(self):
        self.reject("policies/testing.toml", "threat_model_before_code = true",
                    "threat_model_before_code = false", "threat_model_before_code")

    def test_no_token_quality_tradeoff(self):
        self.reject("policies/testing.toml", "allow_token_quality_tradeoff = false",
                    "allow_token_quality_tradeoff = true", "allow_token_quality_tradeoff")

    def test_network_egress_denied(self):
        self.reject("policies/permissions.toml", 'default_egress = "deny"',
                    'default_egress = "allow"', "default_egress")

    def test_no_open_proxy(self):
        self.reject("policies/permissions.toml", "freeform_proxy = false",
                    "freeform_proxy = true", "freeform_proxy")

    def test_network_broker_failure_closed(self):
        self.reject("policies/permissions.toml", 'broker_unavailable = "deny"',
                    'broker_unavailable = "allow"', "broker_unavailable")

    def test_no_worker_shared_cache_writes(self):
        self.reject("policies/permissions.toml", "cache_writes_by_workers = false",
                    "cache_writes_by_workers = true", "cache_writes_by_workers")

    def test_m6_depends_on_all_runtime_milestones(self):
        self.reject("workflows/development.toml", '["M1", "M2b", "M3", "M4", "M5"]',
                    '["M1"]', "prerequisites")

    def test_no_real_agent_before_offline_proof(self):
        self.reject("policies/testing.toml", "offline_proof_before_real_agent = true",
                    "offline_proof_before_real_agent = false", "offline_proof_before_real_agent")

    def test_watchdog_independent(self):
        self.reject("policies/permissions.toml", "watchdog_independent = true",
                    "watchdog_independent = false", "watchdog_independent")

    def test_no_controller_self_modification(self):
        self.reject("policies/permissions.toml", "candidate_can_modify_trusted_controller = false",
                    "candidate_can_modify_trusted_controller = true", "candidate_can_modify_trusted_controller")

    def test_no_blind_external_retry(self):
        self.reject("policies/permissions.toml", 'unknown_external_outcome = "reconcile_or_block"',
                    'unknown_external_outcome = "retry"', "unknown_external_outcome")
