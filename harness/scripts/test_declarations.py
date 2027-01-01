"""Negative cases for the frozen registers and future v0.0 declarations only."""

import hashlib
import re

import validate
from test_validate import HarnessCase

MATRIX = "specs/acceptance-fd.csv"


class RegisterTests(HarnessCase):
    def test_original_registers_are_unchanged(self):
        for name, expected in {
            "specs/acceptance.csv": "cfb2ce976aeb5717ff8bbb588c40321655089e904071fe90139976265fbd37e6",
            "gates/index.toml": "fff66b2274e5bb3d561721d47fe370f7126014b0766c7b06150440cd78765961",
        }.items():
            with self.subTest(register=name):
                data = (self.root / "harness" / name).read_bytes()
                self.assertEqual(hashlib.sha256(data).hexdigest(), expected)

    def test_current_revision_mismatch(self):
        self.reject("harness.toml", validate.REVISION, "2000-01-01", "spec_revision")

    def test_external_pilot_remains_disabled(self):
        self.reject("harness.toml", "pilot_authorized = false", "pilot_authorized = true",
                    "external_project_pilot_authorized")

    def test_unknown_execute_flag(self):
        self.reject("harness.toml", "[execution]", "[execution]\nrun_now = true", "invalid fields")

    def test_missing_supplement_fails_cli(self):
        (self.root / "harness" / MATRIX).unlink(missing_ok=True)
        result = self.run_cli()
        self.assertEqual(result.returncode, 1)
        self.assertIn("acceptance-fd.csv: missing", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_duplicate_supplement(self):
        self.reject(MATRIX, "V00-82,", "V00-81,", "duplicate ID")

    def test_missing_supplement_id(self):
        self.reject(MATRIX, "V00-82,", "V00-83,", "supplemental IDs")

    def test_wrong_decision_even_if_all_groups_remain(self):
        self.reject(MATRIX, "V00-48,FD-01", "V00-48,FD-16", "decision")

    def test_wrong_baseline_link(self):
        self.reject(MATRIX, "V00-13 V00-14", "V00-13 V00-48", "extends")

    def test_duplicate_baseline_link(self):
        self.reject(MATRIX, "V00-13 V00-14", "V00-14 V00-14", "extends")

    def test_duplicate_entry_across_registers(self):
        self.reject(MATRIX, "select_install_profile", "import_dirty_repo", "duplicate test entry")

    def test_supplement_must_be_mandatory(self):
        self.reject(MATRIX, ",true,", ",false,", "mandatory")

    def test_supplement_must_be_untested(self):
        self.reject(MATRIX, ",not_run", ",passed", "status")

    def test_supplement_requires_independent_owner(self):
        self.reject(MATRIX, ",tester,", ",coder,", "owner")

    def test_missing_negative_case(self):
        self.reject(MATRIX, "negative,evidence", "notes,evidence", "invalid CSV header")

    def test_empty_negative_case(self):
        self.reject(MATRIX, ',"Hide a destination or risk, bundle consent or show stale rights after revocation",',
                    ',,', "invalid CSV row")

    def test_decision_crosswalk_cannot_drift(self):
        self.reject("specs/decisions/0005-v00-freeze.md", "V00-77–82", "V00-77–81", "crosswalk")

    def test_changed_evidence_with_same_id(self):
        self.reject(MATRIX, "zero grants", "implicit grants", "supplement_sha256")

    def test_offline_gate_required_before_live(self):
        self.reject("workflows/development.toml", 'needs = ["M2a"]', 'needs = ["M1"]', "prerequisites")

    def test_offline_gate_requires_independent_tester(self):
        self.reject("workflows/development.toml", '"M2a", role = "tester"', '"M2a", role = "coder"', "role")

    def test_user_cannot_be_assigned_as_an_agent(self):
        self.reject("workflows/ci.toml", 'role = "coder"', 'role = "user"', "unknown role")

    def test_final_milestone_includes_both_m2_steps(self):
        self.reject("workflows/development.toml", '"M0", "M1", "M2a", "M2b"',
                    '"M0", "M1", "M2b"', "prerequisites")

    def test_container_includes_every_required_file(self):
        self.reject("../.dockerignore", "!harness/specs/acceptance-fd.csv", "# omitted",
                    "acceptance-fd.csv")

    def test_container_excludes_local_settings(self):
        self.reject("../.dockerignore", "harness/*/*.local.toml", "# omitted", "local.toml")

    def test_container_copies_ci_input(self):
        self.reject("../Dockerfile", ".github/workflows/ci.yml", "missing.yml", "ci.yml")

    def test_ci_rejects_unverified_action_pin(self):
        self.reject("../.github/workflows/ci.yml", "a309ff8b426b58ec0e2a45f0f869d46889d02405",
                    "a309ff8b426e739ad97725f591ba5e7ba3c8ec65", "action pin")

    def test_ci_every_checkout_discards_credentials(self):
        self.reject("../.github/workflows/ci.yml", "persist-credentials: false",
                    "persist-credentials: true", "persist-credentials")

    def test_ci_still_runs_all_rejection_tests(self):
        self.reject("../.github/workflows/ci.yml", "unittest discover", "unittest test_validate",
                    "unittest discover")

    def test_container_remains_read_only(self):
        self.reject("../.github/workflows/ci.yml", "--read-only", "--privileged", "read-only")


class PolicyTests(HarnessCase):
    def test_every_policy_field_is_required_and_typed(self):
        docs = validate.parse_toml(validate.load_files(self.root))
        validate.check_policies(docs)

        def check_table(table, path):
            for key, value in list(table.items()):
                if isinstance(value, dict):
                    check_table(value, f"{path}.{key}")
                for mutation in ("remove", "malformed"):
                    with self.subTest(table=path, field=key, mutation=mutation):
                        try:
                            if mutation == "remove":
                                del table[key]
                            else:
                                table[key] = [] if isinstance(value, str) else ""
                            with self.assertRaises(validate.Invalid):
                                validate.check_policies(docs)
                        finally:
                            table[key] = value

        for name in validate.POLICIES:
            check_table(docs[f"policies/{name}.toml"], name)

    def mutations(self, policy, *changes):
        """Check independent edits so one denial cannot mask another."""
        name = f"policies/{policy}.toml"
        path = self.root / "harness" / name
        before = path.read_bytes()
        for original, replacement, field in changes:
            with self.subTest(policy=policy, field=field, replacement=replacement):
                try:
                    self.reject(name, original, replacement, re.escape(field))
                finally:
                    path.write_bytes(before)

    def test_selective_installation(self):
        self.mutations("installation",
            ('[profiles.custom]', '[profiles.extra]', "profiles"),
            ('components = []', 'components = ["adapter"]', "components"),
            ('"git_plugin", "ci_plugin"', '"git_plugin"', "components"),
            ('"harness", "skill", "interface"', '"interface"', "select"),
            ('p0_removable = false', 'p0_removable = true', "p0_removable"),
            ('grants_on_install = false', 'grants_on_install = true', "grants_on_install"),
            ('unverified = "Disabled"', 'unverified = "Allowed"', "unverified"))

    def test_upgrade_and_restore(self):
        self.mutations("installation",
            ('"manifest", "lockfile"', '"manifest"', "records"),
            ('"validate", "snapshot"', '"validate"', "change"),
            ('"isolated_acceptance", "restore_on_failure"', '"isolated_acceptance"', "change"),
            ('"revocations", "security_lock"', '"security_lock"', "preserve"),
            ('restore_grants = false', 'restore_grants = true', "restore_grants"))

    def test_consent_center_and_data_flow(self):
        self.mutations("consent",
            ('"authenticated_user"', '"general_manager"', "authority"),
            ('"explicit_opt_in"', '"implicit"', "mode"),
            ('"per_item"', '"bundled"', "choice"),
            ('"Freedom has a cost."', '"Proceed"', "warning"),
            ('"Expired", "Revoked"', '"Expired"', "states"),
            ('"data_types", "destination"', '"data_types"', "fields"),
            ('"history", "last_action"', '"history"', "fields"),
            ('"login", "silence"', '"login"', "never_infer_from"),
            ('new_risk_requires_consent = true', 'new_risk_requires_consent = false',
             "new_risk_requires_consent"))

    def test_effect_checks_and_compound_leases(self):
        self.mutations("consent",
            ('"intersection"', '"union"', "combine"),
            ('"identity", "run"', '"role"', "verify"),
            ('"data_class", "budget"', '"budget"', "intersection"),
            ('"before_each_effect"', '"at_launch"', "recheck"),
            ('"single_use", "deadline"', '"deadline"', "limits"),
            ('"task_completion", "task_cancellation"', '"task_completion"', "limits"),
            ('"earliest"', '"latest"', "expiry"),
            ('delegable = false', 'delegable = true', "delegable"),
            ('"increment_generation"', '"reuse_generation"', "revoke"))

    def test_credential_vault_disabled_and_scoped(self):
        self.mutations("consent",
            ('vault_enabled = false', 'vault_enabled = true', "vault_enabled"),
            ('credential_broker_enabled = false', 'credential_broker_enabled = true',
             "credential_broker_enabled"),
            ('unverified = "Disabled"', 'unverified = "Allowed"', "unverified"),
            ('"result_only"', '"secret"', "returns"),
            ('agent_secret_access = false', 'agent_secret_access = true', "agent_secret_access"),
            ('provider_login_requires_consent = true', 'provider_login_requires_consent = false',
             "provider_login_requires_consent"),
            ('"toml", "context", "logs"', '"logs"', "forbid_secrets_in"),
            ('provider_login_grants_vault = false', 'provider_login_grants_vault = true',
             "provider_login_grants_vault"))

    def test_notification_delivery_is_independent(self):
        self.mutations("notifications",
            ('"high_risk_before", "high_risk_result"', '"high_risk_before"', "mandatory"),
            ('"security_incident"', '"routine"', "mandatory"),
            ('"durable_outbox"', '"best_effort"', "storage"),
            ('audit_required = true', 'audit_required = false', "audit_required"),
            ('persist_before_effect = true', 'persist_before_effect = false', "persist_before_effect"),
            ('delivery_required_for_execution = false', 'delivery_required_for_execution = true',
             "delivery_required_for_execution"),
            ('delivery_grants_consent = false', 'delivery_grants_consent = true',
             "delivery_grants_consent"),
            ('"original_time", "operation_id"', '"operation_id"', "retain"),
            ('"deduplicate", "replay_on_reconnect"', '"deduplicate"', "delivery"),
            ('"block_side_effects"', '"continue"', "missing_evidence"))

    def test_revocation_and_remote_fencing(self):
        self.mutations("lifecycle",
            ('"stop_interruptible"', '"request_stop"', "revocation"),
            ('"reconcile_irreversible"', '"assume_canceled"', "revocation"),
            ('"fail_attempt", "signal_stop"', '"fail_attempt"', "on_timeout"),
            ('"revoke_all", "disconnect"', '"disconnect"', "on_timeout"),
            ('unreachable = "Unknown"', 'unreachable = "Stopped"', "unreachable"),
            ('"local_fence", "service_fence"', '"local_fence"', "replacement_requires"),
            ('"reconciled_effects"', '"retry"', "replacement_requires"),
            ('unsafe_replacement = "block"', 'unsafe_replacement = "allow"', "unsafe_replacement"))

    def test_persistent_strict_timeouts(self):
        self.mutations("lifecycle",
            ('disconnect_minutes = 3', 'disconnect_minutes = 0', "disconnect_minutes"),
            ('disconnect_minutes = 3', 'disconnect_minutes = 3.0', "disconnect_minutes"),
            ('pause_minutes = 12', 'pause_minutes = true', "pause_minutes"),
            ('pause_minutes = 12', 'pause_minutes = 13', "pause_minutes"),
            ('"strictly_greater"', '"greater_or_equal"', "comparison"),
            ('user_configurable = true', 'user_configurable = false', "user_configurable"),
            ('owner = "trusted_core"', 'owner = "agent"', "owner"),
            ('"limits", "utc_deadlines"', '"limits"', "persist"),
            ('"time_zone", "boot_id"', '"boot_id"', "persist"),
            ('"revocations", "security_lock"', '"security_lock"', "persist"),
            ('"monotonic_or_boottime"', '"wall_only"', "elapsed"),
            ('"no_quota_reset"', '"trust_reset"', "uncertain"))

    def test_owned_pause_and_ordinary_wake(self):
        self.mutations("lifecycle",
            ('"attempt_owned_only"', '"all_sessions"', "target"),
            ('"checkpoint", "terminal_C-c"', '"checkpoint"', "on_timeout"),
            ('"bounded_wait", "force_stop"', '"bounded_wait"', "on_timeout"),
            ('"process_groups", "containers", "cgroups", "tmux_sessions"',
             '"tmux_sessions"', "owned"),
            ('"verify_exit", "release_resources"', '"verify_exit"', "on_timeout"),
            ('"event_after_readmission"', '"timer"', "wake"),
            ('model_polling = false', 'model_polling = true', "model_polling"))

    def test_global_security_sleep_cannot_be_bypassed(self):
        self.mutations("lifecycle",
            ('"Canceled", "Security-Locked"', '"Canceled"', "states"),
            ('"any_security_incident"', '"critical_only"', "trigger"),
            ('"global"', '"one_attempt"', "scope"),
            ('"persist_lock", "revoke_all"', '"revoke_all"', "response"),
            ('"stop_all_tasks", "sleep_all_agents"', '"sleep_all_agents"', "response"),
            ('"watchdog", "policy", "audit"', '"policy"', "keep_running"),
            ('unlock = "authenticated_user_only"', 'unlock = "manager"', "unlock"),
            ('wake = "authenticated_user_only"', 'wake = "event"', "wake"),
            ('unlock_implies_wake = false', 'unlock_implies_wake = true', "unlock_implies_wake"),
            ('readmission_required = true', 'readmission_required = false', "readmission_required"),
            ('"restart", "restore", "ordinary_event"', '"restart"', "cannot_unlock"))

    def test_storage_faults_block_effects(self):
        self.mutations("lifecycle",
            ('"disk_full", "sqlite_unwritable"', '"disk_full"', "faults"),
            ('"audit_failure", "checkpoint_failure"', '"audit_failure"', "faults"),
            ('"block_side_effects"', '"allow"', "on_failure"),
            ('"verify_integrity", "reconcile_external"', '"verify_integrity"', "recovery"))

    def test_model_context_requires_verified_facts(self):
        self.mutations("context",
            ('"provider", "model", "version"', '"model"', "identity"),
            ('"official_min", "official_max"', '"official_max"', "facts"),
            ('"default", "max_output"', '"default"', "facts"),
            ('"occupancy", "source", "verified_at"', '"occupancy"', "facts"),
            ('"context_budget", "output_limit", "thinking_level"', '"context_budget"', "settings"),
            ('"Unknown"', '"unlimited"', "missing"),
            ('"verified_bounds_only"', '"guess_from_name"', "limits"),
            ('"minimal_per_task"', '"all_history"', "rebuild"))

    def test_network_and_cache_boundaries(self):
        self.mutations("permissions",
            ('"information", "dependency", "git_ci", "inference"', '"any"', "channels"),
            ('"destination", "redirects"', '"destination"', "validate"),
            ('"bytes", "rate", "time", "media_type"', '"time"', "validate"),
            ('execute_downloads = false', 'execute_downloads = true', "execute_downloads"))
        self.mutations("dependencies",
            ('"verified_public_read_only"', '"shared_writable"', "shared_cache"),
            ('"source", "version", "hash", "freshness"', '"source"', "verify"),
            ('"cache_first"', '"direct"', "lookup"),
            ('miss_grants_access = false', 'miss_grants_access = true', "miss_grants_access"))

    def test_live_preflight_declarations(self):
        self.mutations("testing",
            ('"provider_login", "provider_capability"', '"provider_login"', "preflight"),
            ('"git", "docker", "tmux", "budget", "ci"', '"git"', "preflight"),
            ('"p0_controls"', '"best_effort"', "preflight"),
            ('"block_dispatch"', '"run_anyway"', "missing_preflight"))
        self.mutations("models",
            ('enabled_providers = []', 'enabled_providers = ["example"]', "enabled_providers"),
            ('default_action = "deny"', 'default_action = "allow"', "default_action"))

    def test_reset_sources_and_schedule(self):
        self.mutations("reset-watcher",
            ('enabled = false', 'enabled = true', "enabled"),
            ('interval_minutes = 30', 'interval_minutes = 0', "interval_minutes"),
            ('user_configurable = true', 'user_configurable = false', "user_configurable"),
            ('"official_posts", "official_replies"', '"official_posts"', "sources"),
            ('"scoped_read_only_broker"', '"direct"', "access"),
            ('bypass_access_controls = false', 'bypass_access_controls = true', "bypass_access_controls"),
            ('cache_by = "source_id"', 'cache_by = "text"', "cache_by"),
            ('unchanged = "silent"', 'unchanged = "notify"', "unchanged"),
            ('"discovery_only"', '"quota_evidence"', "third_party"),
            ('"author", "thread", "published_at"', '"author"', "verify"),
            ('"product", "plan", "freshness"', '"product"', "verify"),
            ('"ambiguity_only"', '"each_tick"', "manager"))

    def test_announcements_do_not_confirm_quota(self):
        self.mutations("reset-watcher",
            ('"Confirmed Account Reset"', '"Assumed Reset"', "states"),
            ('"Changed/Canceled", "Expired"', '"Expired"', "states"),
            ('"source_id", "original_zone", "taiwan_time"', '"source_id"', "persist"),
            ('"Asia/Taipei"', '"UTC"', "display_zone"),
            ('"preserve_known_precision"', '"guess_midnight"', "missing_time"),
            ('"joke", "prediction", "stale"', '"stale"', "exclude"),
            ('"notify_verified_new"', '"ignore_new"', "on_revision"),
            ('"notify_change", "notify_cancellation"', '"notify_change"', "on_revision"),
            ('"verified_account_observation"', '"announcement"', "credit_requires"),
            ('source_grants_authority = false', 'source_grants_authority = true', "source_grants_authority"),
            ('"eligibility", "mode", "reason"', '"mode"', "display"))

    def test_controlled_boost(self):
        self.mutations("budgets",
            ('enabled = false', 'enabled = true', "enabled"),
            ('prior_authorization_required = true', 'prior_authorization_required = false',
             "prior_authorization_required"),
            ('verified_available_quota_required = true', 'verified_available_quota_required = false',
             "verified_available_quota_required"),
            ('"near_periodic_reset", "verified_announcement"', '"verified_announcement"', "any_trigger"),
            ('normal_requires_announcement = false', 'normal_requires_announcement = true',
             "normal_requires_announcement"),
            ('periodic_requires_ample_balance = true', 'periodic_requires_ample_balance = false',
             "periodic_requires_ample_balance"),
            ('"verified_scope", "authorized_tasks", "security_unlocked"', '"verified_scope"', "requires"),
            ('"money", "native_limits", "pool_isolation"', '"money"', "preserve"),
            ('borrow_future_quota = false', 'borrow_future_quota = true', "borrow_future_quota"),
            ('"revoked", "expired", "stale", "withdrawn"', '"expired"', "revert"),
            ('"security_sleep", "pause", "normal"', '"normal"', "priority"),
            ('recheck_on_restart = true', 'recheck_on_restart = false', "recheck_on_restart"))

    def test_unrecognized_setting_cannot_grant_authority(self):
        self.mutations("consent",
            ('[credentials]', '[credentials]\nexport_raw = true', "invalid fields"))
