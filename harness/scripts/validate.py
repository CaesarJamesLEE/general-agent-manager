"""Validate the Phase 0 repository without executing any configured action."""

import csv
import hashlib
import io
import posixpath
import re
import sys
from datetime import datetime
from fnmatch import fnmatchcase
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

if sys.version_info < (3, 11):
    sys.exit("Harness validation requires Python 3.11 or newer with tomllib.")

import tomllib

ROOT = Path(__file__).resolve().parents[2]
REVISION = "2027-01-02.1"
BASELINE_REVISION = "2027-01-01.4"
ROLES = "general-manager project-manager researcher tester coder reviewer assistant".split()
WORKFLOWS = "bootstrap development ci release recovery research".split()
POLICIES = ("scope permissions budgets models context testing git dependencies installation "
            "consent lifecycle notifications reset-watcher").split()
CONTRACTS = "task events plugin telemetry handoff checkpoint consent lifecycle reset-watcher".split()
PLAYBOOKS = "grill-me reuse-first-research tdd root-cause-debugging best-of-n restore".split()

CSV_HEADERS = {
    "specs/acceptance.csv": "id,milestone,requirement,mandatory,method,test_entry,environment,owner,evidence,status",
    "specs/acceptance-fd.csv": ("id,decision,extends,milestone,requirement,mandatory,method,"
                                "test_entry,environment,owner,negative,evidence,status"),
    "baseline/capabilities.csv": "id,capability,observation,status",
    "memory/failures.csv": "id,revision,observation,cause,regression_case,evidence",
    "experiments/results-schema.csv": "id,hypothesis,baseline,candidate,revision,environment,seed,metric,unit,value,outcome,evidence",
}
HARNESS_FILES = {
    "harness.toml", "index.md", "baseline/report.md", "principles/engineering.md",
    "specs/architecture.md", "specs/requirements.md", "specs/roadmap.md",
    "specs/decisions/0001-bootstrap.md", "specs/decisions/0002-dot-manager.md",
    "specs/decisions/0003-p0-quality-security.md", "specs/decisions/0004-runtime-safety.md",
    "specs/decisions/0005-v00-freeze.md", "specs/quality-security.md",
    "gates/index.toml", "gates/README.md", "roles/user.md",
    "skills/registry.toml", "skills/lock.toml", "memory/index.md",
    "memory/architecture-decisions.md", "fixtures/README.md", "fixtures/handoff.toml",
    "experiments/protocol.md", "evidence/README.md", "scripts/README.md",
    "scripts/validate.py", "scripts/test_validate.py", "scripts/test_declarations.py", *CSV_HEADERS,
    *(f"roles/{name}.md" for name in ROLES),
    *(f"workflows/{name}.toml" for name in WORKFLOWS),
    *(f"policies/{name}.toml" for name in POLICIES),
    *(f"contracts/{name}.md" for name in CONTRACTS),
    *(f"playbooks/{name}.md" for name in PLAYBOOKS),
}
REQUIRED_FILES = {
    "AGENTS.md", "README.md", "LICENSE", "THIRD_PARTY_NOTICES.md",
    "Dockerfile", ".dockerignore", ".gitignore", ".gitattributes", ".github/workflows/ci.yml",
    *(f"harness/{name}" for name in HARNESS_FILES),
}


class Invalid(ValueError):
    """A static input does not meet the bootstrap contract."""


def require(condition, message):
    if not condition:
        raise Invalid(message)


def nonempty(value):
    return isinstance(value, str) and bool(value.strip())


def names(values):
    return isinstance(values, list) and all(map(nonempty, values)) and len(set(values)) == len(values)


def fields(table, expected, label):
    require(isinstance(table, dict) and set(table) == set(expected.split()), f"{label}: invalid fields")


def constants(table, label, **expected):
    require(isinstance(table, dict), f"{label}: expected a table")
    for key, value in expected.items():
        actual = table.get(key)
        require(type(actual) is type(value) and actual == value, f"{label}: invalid {key}")


def closed(table, label, *, sections="", **expected):
    """Check fixed Phase 0 declarations and reject undeclared options."""
    fields(table, " ".join(expected) + " " + sections, label)
    constants(table, label, **expected)


def load_files(root):
    files = {}
    for name in sorted(REQUIRED_FILES):
        path = root / name
        require(path.resolve() == path and path.is_file(), f"{name}: missing file or symbolic link")
        try:
            files[name] = path.read_bytes().decode("utf-8")
        except (OSError, UnicodeError) as error:
            raise Invalid(f"{name}: unreadable or invalid UTF-8") from error
        require(files[name].strip(), f"{name}: empty file")
    return files


def check_reference(files, directory, target):
    path = posixpath.normpath(posixpath.join(directory, target))
    require(path in files, f"{directory}: unresolved reference {target}")


def check_links(files):
    for path, text in files.items():
        if path.endswith(".md"):
            for target in re.findall(r"\]\(([^)]+)\)", text):
                if not target.startswith("https://"):
                    check_reference(files, posixpath.dirname(path), target)


def check_packaging(files):
    # This repository uses a deny-all rule followed by simple, root-relative
    # patterns. Check that subset only, without invoking Docker or a YAML loader.
    rules = [line.strip() for line in files[".dockerignore"].splitlines()
             if line.strip() and not line.lstrip().startswith("#")]
    require(rules and rules[0] == "**", ".dockerignore: expected deny-all first")
    # Synthetic names only. Never open or enumerate local data.
    excluded = {"harness/policies/example.local.toml", "harness/evidence/local/example.md",
                "harness/fixtures/local/example.toml", ".env", ".git/config"}
    candidates = {path: path.split("/") for path in files.keys() | excluded}
    included = set()
    for rule in rules[1:]:
        pattern = rule.removeprefix("!").split("/")
        require("**" not in pattern, ".dockerignore: unsupported recursive rule")
        for name, parts in candidates.items():
            if len(parts) == len(pattern) and all(map(fnmatchcase, parts, pattern)):
                if rule.startswith("!"):
                    included.add(name)
                else:
                    included.discard(name)
    missing = sorted(files.keys() - included)
    require(not missing, f".dockerignore: required files excluded: {', '.join(missing)}")
    unsafe = sorted(included & excluded)
    require(not unsafe, f".dockerignore: local files included: {', '.join(unsafe)}")

    docker = files["Dockerfile"].splitlines()
    for line in ('COPY --chown=65532:65532 AGENTS.md README.md LICENSE THIRD_PARTY_NOTICES.md '
                 'Dockerfile .dockerignore .gitignore .gitattributes ./',
                 'COPY --chown=65532:65532 .github/workflows/ci.yml .github/workflows/ci.yml',
                 'COPY --chown=65532:65532 harness/ harness/', 'USER 65532:65532',
                 'ENTRYPOINT ["python", "-I", "-B", "harness/scripts/validate.py"]'):
        require(line in docker, f"Dockerfile: missing {line}")
    ci = [line.strip() for line in files[".github/workflows/ci.yml"].splitlines()]
    # Pin independently verified official release commits; update together with CI.
    action_refs = [line for line in ci if line.startswith("- uses:")]
    checkout_ref = "- uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd # v6.0.2"
    python_ref = "- uses: actions/setup-python@a309ff8b426b58ec0e2a45f0f869d46889d02405 # v6.2.0"
    require(action_refs == [checkout_ref, python_ref, checkout_ref],
            "CI: action pin differs from verified release commit")
    credentials = [line for line in ci if line.startswith("persist-credentials:")]
    require(credentials == ["persist-credentials: false"] * 2,
            "CI: both checkouts require persist-credentials: false")
    for line in ('contents: read',
                 'python-version: ["3.11", "3.12", "3.13", "3.14"]',
                 'python-version: ${{ matrix.python-version }}',
                 'run: python -I -B harness/scripts/validate.py',
                 'run: python -I -B -m unittest discover -s harness/scripts -v',
                 'run: docker build --network=none --tag gam-harness:ci .',
                 'run: docker run --rm --network=none --read-only --cap-drop=ALL '
                 '--security-opt=no-new-privileges gam-harness:ci'):
        require(line in ci, f"CI: missing {line}")


def parse_toml(files):
    documents = {}
    for name in sorted(HARNESS_FILES):
        if name.endswith(".toml"):
            try:
                doc = tomllib.loads(files[f"harness/{name}"])
            except tomllib.TOMLDecodeError as error:
                raise Invalid(f"{name}: invalid TOML ({error})") from error
            if name != "fixtures/handoff.toml":
                constants(doc, name, schema_version=1)
            documents[name] = doc
    return documents


def parse_csv(files, name):
    header = CSV_HEADERS[name].split(",")
    reader = csv.reader(io.StringIO(files[f"harness/{name}"], newline=""), strict=True)
    records = {}
    try:
        require(next(reader, None) == header, f"{name}: invalid CSV header")
        for row in reader:
            label = f"{name} line {reader.line_num}"
            require(len(row) == len(header) and all(map(nonempty, row)), f"{label}: invalid CSV row")
            require(row[0] not in records, f"{label}: duplicate ID {row[0]}")
            records[row[0]] = dict(zip(header, row))
    except csv.Error as error:
        raise Invalid(f"{name}: invalid CSV ({error})") from error
    return records


def check_config(docs, files):
    config = docs["harness.toml"]
    closed(config, "harness.toml", sections="paths integrity execution release",
           schema_version=1, project="GAM", release_scope="v0.0", spec_revision=REVISION,
           baseline_revision=BASELINE_REVISION, default_locale="en-US")
    closed(config["paths"], "paths", requirements="specs/requirements.md",
           acceptance="specs/acceptance.csv", supplement="specs/acceptance-fd.csv",
           roles="roles", policies="policies", workflows="workflows", gates="gates/index.toml")
    closed(config["execution"], "execution", implementation_authorized=False,
           external_project_pilot_authorized=False, baseline_required=True,
           independent_tester=True, worktree_isolation=True,
           scope_enforcement=True, deterministic_first=True)
    closed(config["release"], "release", default_branch="stable", all_releases_branch="main",
           feature_branch="dev", integration_branch="test", attempt_namespace="agents",
           ci_plugin="github-actions", require_all_hard_gates=True)
    for path in ("harness/specs/requirements.md", "harness/index.md",
                 "harness/specs/quality-security.md", "harness/specs/decisions/0005-v00-freeze.md"):
        require(REVISION in files[path], f"{path}: missing current revision")


def check_installation(doc):
    closed(doc, "installation", sections="profiles", schema_version=1,
           base="framework protocols cli api plugin_loader p0_controls".split(),
           p0_removable=False, grants_on_install=False, missing="Unavailable", unverified="Disabled",
           records=["manifest", "lockfile"], update="manual_or_user_configured_tracking",
           change=["validate", "snapshot", "isolated_acceptance", "restore_on_failure"],
           review=["dependencies", "versions", "capabilities", "risks"],
           operations=["switch", "uninstall", "export", "import"], restore_grants=False,
           preserve="revocations security_lock policy tests source_versions evidence".split())
    profiles = doc["profiles"]
    fields(profiles, "core_only default custom", "installation profiles")
    closed(profiles["core_only"], "Core Only", components=[])
    closed(profiles["default"], "Default",
           components="web cli_tools provider_plugin git_plugin ci_plugin harness skills themes".split())
    closed(profiles["custom"], "Custom", select=["plugin", "adapter", "harness", "skill", "interface"])


def check_consent(doc):
    closed(doc, "consent", sections="center operation lease credentials", schema_version=1,
           authority="authenticated_user", mode="explicit_opt_in", choice="per_item",
           warning="Freedom has a cost.",
           never_infer_from=("login silence preselection installation ignored_notification "
                             "other_purpose provider_reply untrusted_input").split(),
           new_risk_requires_consent=True, audit="protected_versioned_ledger")
    closed(doc["center"], "consent center", clients=["web", "cli"],
           states=["Allowed", "Denied", "Pending", "Expired", "Revoked"],
           fields=("grantor agent_or_plugin operation scope purpose data_types destination expiry "
                   "policy_source history last_action risk impact consent_version").split(),
           actions=["inspect", "modify", "revoke"])
    closed(doc["operation"], "consent operation",
           verify="identity run role actual_target actual_effect generation".split(),
           combine="intersection", unknown="deny", recheck="before_each_effect",
           intersection=("user_grant workspace project task model provider worker scope lease "
                         "data_class budget operation target").split(),
           atomic_intent=["operation_id", "consent_version", "policy_version", "lease_generation"])
    closed(doc["lease"], "capability lease", short_lived=True, delegable=False,
           limits=("single_use deadline task_completion task_cancellation "
                   "project resource operation purpose").split(),
           expiry="earliest", revoke=["increment_generation", "deny_immediately"])
    closed(doc["credentials"], "credentials", vault_enabled=False, credential_broker_enabled=False,
           unverified="Disabled", provider_login_grants_vault=False,
           provider_login_requires_consent=True, purpose_consent_required=True,
           allowed_operations=["sign", "authenticate"], returns="result_only", agent_secret_access=False,
           forbid_secrets_in="toml context logs audit exports handoffs".split())


def check_notifications(doc):
    closed(doc, "notifications", schema_version=1,
           mandatory=["high_risk_before", "high_risk_result", "security_incident"],
           storage="durable_outbox", audit_required=True, persist_before_effect=True,
           missing_evidence="block_side_effects", delivery_required_for_execution=False,
           delivery_grants_consent=False, delivery=["deduplicate", "replay_on_reconnect"],
           execution_requires=["current_authorization", "safety_gates", "durable_evidence"],
           retain="original_time operation_id event_id scope consent_version outcome".split(),
           customizable=["timing", "content", "interval", "milestones", "daily_report"])


def check_lifecycle(doc):
    closed(doc, "lifecycle", sections="clock disconnect pause security storage", schema_version=1,
           states=("Queued Ready Starting Running Verifying Accepted Failed Blocked Paused "
                   "Sleeping Offline Unknown Canceled Security-Locked").split(),
           revocation=["fence_immediately", "stop_interruptible", "reconcile_irreversible", "report"],
           owned=["process_groups", "containers", "cgroups", "tmux_sessions"])
    closed(doc["clock"], "clock", owner="trusted_core", disconnect_minutes=3, pause_minutes=12,
           comparison="strictly_greater", user_configurable=True, elapsed="monotonic_or_boottime",
           persist=("limits utc_deadlines time_zone boot_id last_contact pause_start budget_windows "
                    "reservations revocations security_lock").split(),
           uncertain=["no_extension", "no_quota_reset", "no_new_high_risk_grant"])
    closed(doc["disconnect"], "disconnect",
           on_timeout=["fail_attempt", "signal_stop", "revoke_all", "disconnect"],
           reachable="verify_termination", unreachable="Unknown", unsafe_replacement="block",
           replacement_requires=["local_fence", "service_fence", "reconciled_effects", "fresh_admission"])
    closed(doc["pause"], "pause", target="attempt_owned_only", model_polling=False,
           on_timeout="checkpoint terminal_C-c bounded_wait force_stop verify_exit release_resources".split(),
           wake="event_after_readmission")
    closed(doc["security"], "security", trigger="any_security_incident", scope="global",
           response=("persist_lock revoke_all stop_all_tasks sleep_all_agents last_confirmed_checkpoint "
                     "preserve_evidence notify_user").split(),
           keep_running=["watchdog", "policy", "audit"],
           unlock="authenticated_user_only", wake="authenticated_user_only",
           unlock_implies_wake=False, readmission_required=True,
           cannot_unlock="restart restore ordinary_event manager agent unlimited".split())
    closed(doc["storage"], "storage",
           faults="disk_full sqlite_unwritable audit_failure checkpoint_failure missing_evidence".split(),
           on_failure=["block_side_effects", "preserve_last_confirmed", "notify_user"],
           recovery=["verify_integrity", "reconcile_external", "revalidate_authority"])


def check_budget(budget):
    closed(budget, "budgets", sections="manager custom unlimited reset_boost warning_ratio",
           schema_version=1, mode="limited", timezone="UTC", daily_weekly_quota_share="1/7",
           native_windows=["five_hour", "weekly", "provider_specific"],
           short_reset_refreshes_daily_cap=False, prefer_expiring_quota=True, manager_first=True,
           atomic_reservations=True, unknown_upper_bound="deny", allow_extra_paid_api=False,
           on_exhausted="checkpoint_pause_notify")
    closed(budget["manager"], "manager", sections="reserve_ratio", reserve_inside_cap=True)
    for value in (budget["warning_ratio"], budget["manager"]["reserve_ratio"]):
        require(type(value) in (float, int) and 0 <= value <= 1, "budgets: invalid ratio")
    closed(budget["custom"], "custom", user_defined_limits=True)
    closed(budget["unlimited"], "unlimited", explicit_opt_in=True,
           monitor_usage=True, enforce_provider_limits=True, disable_only_selected_limits=True)
    closed(budget["reset_boost"], "reset_boost", enabled=False,
           prior_authorization_required=True, verified_available_quota_required=True,
           preserve_api_caps=True, on_expiry_or_stale_data="normal",
           any_trigger=["near_periodic_reset", "verified_announcement"],
           normal_requires_announcement=False, periodic_requires_ample_balance=True,
           requires=["verified_scope", "authorized_tasks", "security_unlocked", "finite_expiry"],
           temporary_changes=["qualified_model_quality", "parallelism", "best_of_n"],
           preserve=["money", "native_limits", "pool_isolation", "manager_reserve", "quality_gates"],
           borrow_future_quota=False, revert=["revoked", "expired", "stale", "withdrawn"],
           pause=["insufficient_quota", "unknown_quota"],
           priority=["security_sleep", "pause", "normal"], recheck_on_restart=True)


def check_reset_watcher(doc):
    closed(doc, "reset watcher", schema_version=1, enabled=False, interval_minutes=30,
           user_configurable=True, scheduler="deterministic", source="tibo_official_x",
           sources=["official_posts", "official_replies"], access="scoped_read_only_broker",
           bypass_access_controls=False, cache_by="source_id",
           third_party="discovery_only", manager="ambiguity_only", unchanged="silent",
           verify="original author thread published_at reset_time_or_range product plan freshness".split(),
           exclude="joke prediction stale past_reset individual_reward inapplicable_plan".split(),
           states=["Unverified", "Announced", "Scheduled", "Confirmed Account Reset",
                   "Changed/Canceled", "Expired"],
           persist=("source_id original_zone taiwan_time precision scope status policy_version "
                    "evidence_ref source_revision").split(),
           display_zone="Asia/Taipei", missing_time="preserve_known_precision",
           on_revision=["deduplicate", "notify_verified_new", "notify_change", "notify_cancellation"],
           credit_requires="verified_account_observation", source_grants_authority=False,
           display="last_success coverage_gaps announcement account_confirmation eligibility mode reason".split())


def check_models(models, context):
    closed(models, "models", sections="general_manager", schema_version=1,
           enabled_providers=[], default_action="deny", allow_automatic_purchase=False,
           allow_quality_downgrade=False, exhaustion="pause_and_notify",
           fallback_requires="scope data_permission capability context quality budget".split(),
           selection="capability scope quality cost deadline".split(), usage_history_days=30,
           protect_active_and_recovery_evidence=True)
    closed(models["general_manager"], "manager model policy",
           preferred_operator="openai-dot", transport="local-gam-cli",
           native_external_agent_adapter=False, qualified_backup_allowed=True,
           exclusive_lease=True, unknown_usage="unknown",
           external_agent_research_earliest="v0.5")
    closed(context, "context", schema_version=1, sections="registry",
           required="revision role task permissions acceptance dependencies budget".split(),
           selection=["scope", "search", "deduplicate", "reference_large_artifacts"],
           compact_only_if_needed=True, on_overflow="split_or_escalate", rebuild="minimal_per_task",
           preserve=["required", "source_revision", "failure_causes", "evidence"])
    closed(context["registry"], "model registry", identity=["provider", "model", "version"],
           facts="official_min official_max default max_output occupancy source verified_at".split(),
           settings=["context_budget", "output_limit", "thinking_level"],
           missing="Unknown", limits="verified_bounds_only")


def check_policies(docs):
    check_installation(docs["policies/installation.toml"])
    check_consent(docs["policies/consent.toml"])
    check_notifications(docs["policies/notifications.toml"])
    check_lifecycle(docs["policies/lifecycle.toml"])
    check_budget(docs["policies/budgets.toml"])
    check_reset_watcher(docs["policies/reset-watcher.toml"])
    check_models(docs["policies/models.toml"], docs["policies/context.toml"])
    check_permissions(docs["policies/permissions.toml"])
    check_testing(docs["policies/testing.toml"])
    closed(docs["policies/scope.toml"], "scope", schema_version=1, default_access="deny",
           levels="workspace project task agent attempt run".split(),
           isolate="data memory credentials cache evidence".split(),
           enforce_each_request=True, cross_workspace_reads=False, external_projects=False)
    closed(docs["policies/git.toml"], "git", schema_version=1, default_branch="stable",
           protected_targets=["test", "dev", "stable", "main"], attempt_pr_target="test",
           attempt_pattern="agents/<task>/<attempt>", integration="merge", feature="squash",
           milestone="squash", release="squash_and_tag", isolate_writable_worktrees=True,
           retest_on_target_change=True, allow_force_push=False, allow_tag_replacement=False,
           require_promotion_ledger=True)
    closed(docs["policies/dependencies.toml"], "dependencies", schema_version=1,
           prefer="existing_tool library_or_api fork isolated_module design new_code".split(),
           review="source revision license permissions transitive_dependencies rollback".split(),
           measure="install_size cold_start idle_memory idle_cpu disk_io tests concurrency".split(),
           threshold_basis="measured_baseline", automatic_install=False,
           shared_cache="verified_public_read_only", private_cache="workspace",
           writable_outputs="attempt", protect_recovery_pins=True, lookup="cache_first",
           verify=["source", "version", "hash", "freshness"], miss_grants_access=False)
    closed(docs["skills/registry.toml"], "registry", schema_version=1, automatic_install=False,
           required_metadata="name version source license hash roles permissions usage_ref".split(),
           skills=[], lockfile="skills/lock.toml")
    closed(docs["skills/lock.toml"], "lock", schema_version=1, skills=[])


def check_permissions(doc):
    closed(doc, "permissions", sections="assistant general_manager network runtime_authority",
           schema_version=1, default_access="deny", plugin_classes=["core", "community"],
           plugin_sandbox="docker", host_operations="broker_only", raw_credentials=False,
           host_socket=False, privileged_plugins=False, protected_acceptance_writers=["tester"])
    closed(doc["assistant"], "assistant", access="scoped_read_only",
           manager_events=["requirements.changed"], explicit_user_edit_required=True,
           dispatch=False)
    closed(doc["general_manager"], "manager permissions",
           authorization="explicit_scoped_operator", transport="local-gam-cli",
           enforce_core_policy=True, exclusive_lease=True, stale_lease_action="deny",
           allow_capability_escalation=False, background_schedule_authorized=False)
    closed(doc["network"], "network permissions",
           channels=["information", "dependency", "git_ci", "inference"],
           validate="destination redirects bytes rate time media_type data_class".split(),
           execute_downloads=False, default_egress="deny", typed_brokers_only=True,
           freeform_proxy=False, raw_credential_forwarding=False,
           untrusted_content_authorizes_actions=False, cache_scope_isolation=True,
           cache_writes_by_workers=False, protected_destination_access=False,
           broker_unavailable="deny")
    closed(doc["runtime_authority"], "runtime authority",
           agent_can_edit_trusted_state=False, provider_transport_isolation_required=True,
           candidate_can_modify_trusted_controller=False, provider_transport_grants_tool_egress=False,
           trusted_test_driver_external_to_candidate=True, watchdog_independent=True,
           revoke_before_replacement=True, unknown_external_outcome="reconcile_or_block")


def check_testing(doc):
    closed(doc, "testing", sections="p0 runtime_admission", schema_version=1,
           independent_tester=True, protect_acceptance=True,
           local="format lint type_check unit smoke".split(),
           future_ci="unit integration e2e contract regression security build release_conditions".split(),
           require_matching_commit=True, require_matching_revision=True,
           missing_evidence="block", fixture_counts_as_live_run=False)
    closed(doc["p0"], "P0 testing", priority="P0", shift_left=True, threat_model_before_code=True,
           independent_acceptance_before_code=True, negative_tests_before_code=True,
           security_controls_with_feature=True, mandatory_regression_before_merge=True,
           test_oracle_validation=True, skip_or_unknown="block",
           unresolved_material_security_risk="block",
           allow_token_quality_tradeoff=False, deterministic_first=True)
    closed(doc["runtime_admission"], "runtime admission",
           preflight="provider_login provider_capability git docker tmux budget ci p0_controls".split(),
           missing_preflight="block_dispatch", offline_proof_before_real_agent=True,
           require_initial_budget_reservation=True, require_sandbox_and_authorization=True,
           require_atomic_outbox_and_inbox=True, require_stop_and_fencing=True,
           require_independent_test_driver=True, unknown_limit="deny")


def index_by_id(items, label):
    require(isinstance(items, list) and items, f"{label}: expected a nonempty list")
    records = {}
    for item in items:
        require(isinstance(item, dict) and nonempty(item.get("id")), f"{label}: missing ID")
        key = item["id"]
        require(key not in records, f"{label}: duplicate ID {key}")
        records[key] = item
    return records


def check_workflows(docs):
    for name in WORKFLOWS:
        workflow = docs[f"workflows/{name}.toml"]
        fields(workflow, "schema_version id mode steps", name)
        mode = "manual" if name == "bootstrap" else "planned"
        constants(workflow, name, id=name, mode=mode)
        steps = index_by_id(workflow["steps"], name)
        graph = {}
        for key, step in steps.items():
            label = f"{name}/{key}"
            fields(step, "id role needs outcome", label)
            require(step["role"] in ROLES, f"{label}: unknown role")
            require(nonempty(step["outcome"]), f"{label}: missing outcome")
            needs = step["needs"]
            require(names(needs) and set(needs) <= steps.keys(), f"{label}: invalid dependency")
            graph[key] = set(needs)
        try:
            TopologicalSorter(graph).prepare()
        except CycleError as error:
            raise Invalid(f"{name}: dependency cycle") from error
        if name == "development":
            expected = {
                "M0": set(), "M1": {"M0"}, "M2a": {"M1"}, "M2b": {"M2a"},
                "M3": {"M1", "M2b"}, "M4": {"M1", "M2b"},
                "M5": {"M1", "M2b", "M4"}, "M6": {"M1", "M2b", "M3", "M4", "M5"},
                "M7": {"M0", "M1", "M2a", "M2b", "M3", "M4", "M5", "M6"},
            }
            require(graph == expected, "development: invalid milestones or prerequisites")
            for key, role in (("M1", "tester"), ("M2a", "tester"), ("M7", "reviewer")):
                constants(steps[key], key, role=role)


FD_GROUPS = {
    "FD-01": (48, 49), "FD-02": (50, 51), "FD-03": (52, 53), "FD-04": (54, 55),
    "FD-05": (56, 57), "FD-06": (58,), "FD-07": (59, 60), "FD-08": (61, 62),
    "FD-09": (63, 64), "FD-10": (65, 66), "FD-11": (67, 68), "FD-12": (69, 70),
    "FD-13": (71, 72), "FD-14": (73, 74), "FD-15": (75, 76), "FD-16": (77, 78, 79, 80, 81, 82),
}


def check_crosswalk(markdown):
    expected = []
    for group, ids in FD_GROUPS.items():
        span = f"V00-{ids[0]}" + (f"–{ids[-1]}" if len(ids) > 1 else "")
        expected.append((group, span))
    actual = re.findall(r"^\| (FD-\d+) \| (\S+) \|", markdown, re.MULTILINE)
    require(actual == expected, "decision crosswalk: inconsistent groups or product IDs")


def check_acceptance(rows, supplement):
    require(set(rows) == {f"V00-{i:02}" for i in range(1, 48)}, "invalid product IDs")
    decisions = {f"V00-{i}": group for group, ids in FD_GROUPS.items() for i in ids}
    require(supplement.keys() == decisions.keys(), "invalid supplemental IDs")
    entries = set()
    for key, row in (rows | supplement).items():
        constants(row, key, mandatory="true", status="not_run")
        require(row["owner"] in ("tester", "reviewer"), f"{key}: invalid owner")
        if key in supplement:
            constants(row, key, decision=decisions[key])
            refs = row["extends"].split(" ")
            require(names(refs) and set(refs) <= rows.keys(), f"{key}: invalid extends")
            require(row["milestone"] in ("M2a", "M2b", "M3", "M4", "M5", "M6"),
                    f"{key}: invalid milestone")
        else:
            require(re.fullmatch(r"M[1-7]", row["milestone"]), f"{key}: invalid milestone")
        entry = row["test_entry"]
        require(re.fullmatch(r"[a-z][a-z0-9_]*", entry) and entry not in entries,
                f"{key}: invalid or duplicate test entry")
        entries.add(entry)


def check_gates(doc, files):
    fields(doc, "schema_version spec_revision gates", "gates")
    constants(doc, "gates", spec_revision=BASELINE_REVISION)
    gates = index_by_id(doc["gates"], "gates")
    require(set(gates) == {f"H00-{i:02}" for i in range(1, 11)}, "invalid harness gate IDs")
    for key, gate in gates.items():
        fields(gate, "id requirement method references status", key)
        constants(gate, key, method="static" if key == "H00-04" else "review", status="not_run")
        require(nonempty(gate["requirement"]), f"{key}: missing requirement")
        refs = gate["references"]
        require(names(refs) and refs, f"{key}: invalid references")
        for ref in refs:
            check_reference(files, "harness", ref)


def check_fixture(doc):
    fields(doc, "event handoff", "fixture")
    event, handoff = doc["event"], doc["handoff"]
    fields(event, "schema_version event_id source_event_id sequence scope task_id attempt_id "
           "run_id source event_type observed_at payload_ref", "event")
    fields(handoff, "task_id attempt_id run_id from_role to_role status summary changes "
           "test_result evidence blocker next", "handoff")
    constants(event, "event", schema_version=1, source="broker", event_type="agent.handoff",
              payload_ref="handoff", scope="project:sample")
    sequence = event["sequence"]
    require(type(sequence) is int and sequence > 0, "event: invalid sequence")
    for key in sorted(event.keys() - {"schema_version", "sequence"}):
        require(nonempty(event[key]), f"event: invalid {key}")
    try:
        datetime.strptime(event["observed_at"], "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as error:
        raise Invalid("event: invalid UTC timestamp") from error
    for key in ("task_id", "attempt_id", "run_id"):
        require(handoff[key] == event[key], f"handoff: mismatched {key}")
    for key in ("from_role", "to_role"):
        require(handoff[key] in ROLES and handoff[key] != "assistant", f"handoff: invalid {key}")
    constants(handoff, "handoff", status="blocked", test_result="not_run")
    for key in ("changes", "evidence"):
        require(names(handoff[key]), f"handoff: invalid {key}")
    for key in ("summary", "blocker", "next"):
        require(nonempty(handoff[key]), f"handoff: missing {key}")


def digest(text):
    return hashlib.sha256(text.encode("utf-8"))


def validate(root):
    files = load_files(root)
    check_links(files)
    check_packaging(files)
    docs = parse_toml(files)
    tables = {name: parse_csv(files, name) for name in CSV_HEADERS}
    check_config(docs, files)
    check_policies(docs)
    check_workflows(docs)
    check_acceptance(tables["specs/acceptance.csv"], tables["specs/acceptance-fd.csv"])
    check_crosswalk(files["harness/specs/decisions/0005-v00-freeze.md"])
    check_gates(docs["gates/index.toml"], files)
    check_fixture(docs["fixtures/handoff.toml"])
    closed(docs["harness.toml"]["integrity"], "integrity",
           acceptance_sha256=digest(files["harness/specs/acceptance.csv"]).hexdigest(),
           supplement_sha256=digest(files["harness/specs/acceptance-fd.csv"]).hexdigest(),
           gates_sha256=digest(files["harness/gates/index.toml"]).hexdigest())

    # Exclude the record that contains the digest to avoid a circular dependency.
    snapshot = hashlib.sha256()
    for path in sorted(files):
        if path != "harness/evidence/README.md":
            snapshot.update(path.encode("utf-8") + b"\0" + digest(files[path]).digest())
    return snapshot.hexdigest()


if __name__ == "__main__":
    try:
        result = validate(ROOT)
    except (Invalid, OSError, RuntimeError) as error:
        sys.exit(f"Harness validation failed: {error}")
    print(f"Harness validation passed ({len(REQUIRED_FILES)} files, {len(WORKFLOWS)} workflows).")
    print("82 product criteria (47 original + 35 supplemental) and 10 harness gates remain not_run.")
    print(f"Input SHA-256 {result}")
