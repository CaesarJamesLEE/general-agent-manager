"""Offline synthetic transaction ledger; never grants dispatch authority.

Static path checks assume a quiescent Core-owned workspace. Concurrent
filesystem substitution and OS-level isolation require later independent gates.
"""

from contextlib import contextmanager, closing
from dataclasses import asdict, dataclass
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import time
from uuid import uuid4

from . import REVISION
from .paths import absent, checked, regular

try:
    import fcntl
except ImportError:  # The guarded live ledger is POSIX-only for now.
    fcntl = None


_LIVE_MUTEX = threading.Lock()
_LIVE_TIMEOUT = 5.0


class LedgerRejected(Exception):
    """An offline ledger request was rejected."""


class LedgerConflict(LedgerRejected):
    """An immutable identifier or active task conflicts."""


class LedgerStorageError(Exception):
    """An offline ledger storage operation failed."""


@dataclass(frozen=True)
class ClockSample:
    boot_id: str
    utc_ns: int
    boottime_ns: int


@dataclass(frozen=True)
class WindowLimit:
    window_id: str
    pool_id: str
    unit: str
    cap: int
    spent: int
    worker_spent: int
    manager_reserve: int
    start_utc_ns: int
    end_utc_ns: int


@dataclass(frozen=True)
class ReservationBound:
    window_id: str
    amount: int


@dataclass(frozen=True)
class DispatchIntent:
    operation_id: str
    idempotency_key: str
    project_id: str
    task_id: str
    attempt_id: str
    run_id: str
    worker_id: str
    actor_id: str
    role: str
    base_commit: str
    candidate_commit: str
    test_digest: str
    requirement_revision: str
    acceptance_revision: str
    consent_revision: str
    policy_revision: str
    lease_generation: int
    security_epoch: int
    pool_id: str
    target_ref: str
    payload_digest: str
    bounds: tuple[ReservationBound, ...]


@dataclass(frozen=True)
class OfflineAdmission:
    admission_id: str
    intent: DispatchIntent
    boot_id: str
    expires_utc_ns: int
    expires_boottime_ns: int
    current_generation: int
    revoked: bool = False


@dataclass(frozen=True)
class OfflineReceipt:
    event_id: str
    source_event_id: str
    sequence: int
    source: str
    operation_id: str
    project_id: str
    task_id: str
    attempt_id: str
    run_id: str
    lease_generation: int
    security_epoch: int
    consent_revision: str
    policy_revision: str
    boot_id: str
    observed_utc_ns: int
    observed_boottime_ns: int
    external_ref: str | None
    outcome: str
    evidence_digest: str


@dataclass(frozen=True)
class OfflineSettlement:
    settlement_id: str
    operation_id: str
    receipt_event_id: str
    evidence_digest: str
    usage: tuple[ReservationBound, ...]


@dataclass(frozen=True)
class OfflineCheckpointBinding:
    commit: str
    settings_digest: str
    requirement_revision: str
    acceptance_revision: str
    policy_revision: str
    consent_revision: str


@dataclass(frozen=True)
class OfflineCheckpointManifest:
    checkpoint_id: str
    workspace: str
    source_db_path: str
    backup_path: str
    schema_version: int
    authority_kind: str
    binding: OfflineCheckpointBinding
    backup_sha256: str
    state_sha256: str
    size_bytes: int


@dataclass(frozen=True)
class OfflinePrincipal:
    principal_id: str
    project_id: str
    task_id: str
    attempt_id: str
    run_id: str
    worker_id: str
    actor_id: str
    role: str
    provider_id: str
    model_id: str


@dataclass(frozen=True)
class OfflineEffect:
    channel: str
    operation: str
    target_id: str
    resource_id: str
    purpose: str
    data_class: str
    destination_id: str
    risk: str
    impact_digest: str


@dataclass(frozen=True)
class OfflineConsentDecision:
    decision_id: str
    grantor_id: str
    principal_id: str
    intent: DispatchIntent
    effect: OfflineEffect
    decision: str
    boot_id: str
    expires_utc_ns: int
    expires_boottime_ns: int
    generation: int
    security_epoch: int
    allowed_layers: tuple[str, ...]


@dataclass(frozen=True)
class OfflineCapability:
    capability_id: str
    decision_id: str
    principal_id: str
    intent: DispatchIntent
    effect: OfflineEffect
    boot_id: str
    expires_utc_ns: int
    expires_boottime_ns: int
    generation: int
    security_epoch: int
    single_use: bool
    delegable: bool


@dataclass(frozen=True)
class OfflineConsentRequest:
    request_id: str
    principal_id: str
    capability_id: str
    intent: DispatchIntent
    effect: OfflineEffect
    provider_id: str
    model_id: str


@dataclass(frozen=True)
class OfflineRevocation:
    command_id: str
    decision_id: str
    grantor_id: str
    expected_generation: int
    evidence_digest: str


@dataclass(frozen=True)
class OfflineQuotaPolicy:
    policy_id: str
    pool_id: str
    provider_id: str
    model_id: str
    policy_revision: str
    mode: str
    timezone: str
    required_limits: tuple[str, ...]
    allow_extra_paid_api: bool
    source_id: str


@dataclass(frozen=True)
class OfflineQuotaObservation:
    observation_id: str
    window_id: str
    limit_id: str
    pool_id: str
    provider_id: str
    model_id: str
    kind: str
    unit: str
    source_id: str
    quality: str
    cap: int | None
    spent: int | None
    worker_spent: int | None
    boot_id: str
    observed_utc_ns: int
    observed_boottime_ns: int
    expires_utc_ns: int
    expires_boottime_ns: int
    start_utc_ns: int
    end_utc_ns: int
    reset_epoch: str
    basis_window_id: str | None


@dataclass(frozen=True)
class OfflineQuotaRequest:
    request_id: str
    policy_id: str
    intent: DispatchIntent
    provider_id: str
    model_id: str
    requires_extra_paid_api: bool


@dataclass(frozen=True)
class OfflineBrokerRequest:
    broker_request_id: str
    consent_request: OfflineConsentRequest
    quota_request: OfflineQuotaRequest


@dataclass(frozen=True)
class OfflineWorkerSpec:
    spec_id: str
    image_digest: str
    candidate_commit: str
    tree_digest: str
    fixture_digest: str
    cpu_millis: int
    memory_bytes: int
    pids_limit: int
    scratch_bytes: int
    scratch_inodes: int
    wall_ns: int
    idle_ns: int
    max_frame_bytes: int
    max_response_bytes: int
    max_input_bytes: int
    max_output_bytes: int
    max_requests: int


@dataclass(frozen=True)
class OfflineWorkerBinding:
    binding_id: str
    spec_id: str
    broker_request_id: str
    operation_id: str
    claim_id: str
    ownership_token: str


@dataclass(frozen=True)
class OfflineBrokerMessage:
    request_id: str
    effect: OfflineEffect
    payload_digest: str


@dataclass(frozen=True)
class OfflineBrokerFrameFixture:
    binding_id: str
    message: OfflineBrokerMessage
    response_text: str
    response_digest: str


@dataclass(frozen=True)
class OfflineWatchdogConfig:
    config_id: str
    revision: str
    timezone: str
    disconnect_ns: int = 180_000_000_000
    pause_ns: int = 720_000_000_000


@dataclass(frozen=True)
class OfflineWatchRun:
    run_id: str
    broker_request_id: str
    operation_id: str
    claim_id: str
    binding_id: str
    session_id: str
    config_id: str
    ownership_token: str
    location: str


@dataclass(frozen=True)
class OfflineWatchEvent:
    event_id: str
    run_id: str
    ownership_token: str
    lease_generation: int
    security_epoch: int
    kind: str
    evidence_digest: str


APP_ID = int.from_bytes(b"GAML", "big")
@dataclass(frozen=True)
class OfflineSecurityIncident:
    incident_id: str
    expected_epoch: int
    evidence_digest: str


SCHEMA_VERSION = 11
MAX_INT = (1 << 63) - 1
MAX_STATE = 64 * 1024 * 1024
MAX_ROWS = 4096
MAX_FRAME = 64 * 1024
WORKER_EFFECTS = {"information": "read-fixture", "dependency": "read-manifest", "git_ci": "inspect-fixture", "inference": "infer-fixture"}
WORKER_REASONS = {"invalid-frame", "identity-denied", "consent-denied", "quota-denied", "limit-exceeded", "fixture-denied"}
DAY_NS = 86400 * 10**9
CHECKPOINT_SCHEMA = "CREATE TABLE checkpoint_metadata (singleton INTEGER PRIMARY KEY CHECK(singleton=1), document TEXT NOT NULL)"
CHECKPOINT_TIMEOUT = 5.0
OUTCOMES = {"unknown", "confirmed-succeeded", "confirmed-failed", "confirmed-not-started"}
MANAGERS = {"general-manager", "project-manager"}
ROLES = MANAGERS | {"researcher", "tester", "coder", "reviewer", "assistant"}
CONSENT_LAYERS = {"user", "workspace", "project", "task", "provider", "model", "worker", "scope", "lease",
                  "data-class", "budget", "operation", "target"}
EFFECT_CHANNELS = {"information", "dependency", "git_ci", "inference", "local-effect"}


def _uint_column(name):
    return f"{name} INTEGER NOT NULL CHECK(typeof({name})='integer' AND {name}>=0)"


def _bool_column(name):
    return f"{name} INTEGER NOT NULL CHECK(typeof({name})='integer' AND {name} IN (0,1))"


ROLE_VALUES = ",".join("'" + role + "'" for role in sorted(ROLES))
STATUS = "status TEXT NOT NULL CHECK(status='prepared')"
SCHEMA = (
    "CREATE TABLE scope (workspace TEXT PRIMARY KEY, db_path TEXT NOT NULL, authority_kind TEXT NOT NULL CHECK(authority_kind='offline-synthetic'))",
    f"CREATE TABLE clock (singleton INTEGER PRIMARY KEY CHECK(singleton=1), boot_id TEXT NOT NULL, {_uint_column('utc_ns')}, {_uint_column('boottime_ns')}, {_bool_column('trusted')})",
    f"CREATE TABLE security (singleton INTEGER PRIMARY KEY CHECK(singleton=1), {_uint_column('epoch')}, {_bool_column('locked')})",
    f"CREATE TABLE windows (window_id TEXT PRIMARY KEY, pool_id TEXT NOT NULL, unit TEXT NOT NULL CHECK(unit IN ('tokens','microdollars','count')), {_uint_column('cap')}, {_uint_column('spent')}, {_uint_column('worker_spent')}, {_uint_column('manager_reserve')}, {_uint_column('start_utc_ns')}, {_uint_column('end_utc_ns')}, CHECK(worker_spent<=spent AND manager_reserve<=cap AND start_utc_ns<end_utc_ns))",
    f"CREATE TABLE admissions (admission_id TEXT PRIMARY KEY, intent TEXT NOT NULL, boot_id TEXT NOT NULL, {_uint_column('expires_utc_ns')}, {_uint_column('expires_boottime_ns')}, {_uint_column('current_generation')}, {_bool_column('revoked')}, {_bool_column('used')})",
    f"CREATE TABLE tasks (project_id TEXT NOT NULL, task_id TEXT NOT NULL, {STATUS}, requirement_revision TEXT NOT NULL, acceptance_revision TEXT NOT NULL, PRIMARY KEY(project_id,task_id))",
    f"CREATE TABLE attempts (project_id TEXT NOT NULL, task_id TEXT NOT NULL, attempt_id TEXT NOT NULL, branch TEXT NOT NULL, {STATUS}, base_commit TEXT NOT NULL, candidate_commit TEXT NOT NULL, test_digest TEXT NOT NULL, PRIMARY KEY(project_id,task_id,attempt_id), FOREIGN KEY(project_id,task_id) REFERENCES tasks(project_id,task_id))",
    f"CREATE TABLE runs (run_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, task_id TEXT NOT NULL, attempt_id TEXT NOT NULL, worker_id TEXT NOT NULL, actor_id TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ({ROLE_VALUES})), {STATUS}, {_uint_column('lease_generation')}, {_uint_column('security_epoch')}, FOREIGN KEY(project_id,task_id,attempt_id) REFERENCES attempts(project_id,task_id,attempt_id))",
    "CREATE TABLE operations (operation_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, task_id TEXT NOT NULL, idempotency_key TEXT NOT NULL, admission_id TEXT UNIQUE NOT NULL REFERENCES admissions(admission_id), run_id TEXT UNIQUE NOT NULL REFERENCES runs(run_id), intent TEXT NOT NULL, intent_digest TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('prepared','claimed')), settlement_id TEXT UNIQUE REFERENCES settlements(settlement_id), broker_request_id TEXT UNIQUE REFERENCES broker_decisions(broker_request_id), UNIQUE(project_id,task_id,idempotency_key))",
    f"CREATE TABLE reservations (reservation_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL REFERENCES operations(operation_id), window_id TEXT NOT NULL REFERENCES windows(window_id), {_uint_column('amount')}, {_bool_column('is_worker')}, UNIQUE(operation_id,window_id))",
    "CREATE TABLE audit (event_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL REFERENCES operations(operation_id), event TEXT NOT NULL)",
    "CREATE TABLE outbox (outbox_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL REFERENCES operations(operation_id), event TEXT NOT NULL, delivery_status TEXT NOT NULL DEFAULT 'pending' CHECK(delivery_status IN ('pending','delivered')), ack_id TEXT UNIQUE REFERENCES acks(ack_id), CHECK((delivery_status='pending' AND ack_id IS NULL) OR (delivery_status='delivered' AND ack_id IS NOT NULL)))",
    "CREATE TABLE receipt_fixtures (event_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    f"CREATE TABLE claims (claim_id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), boot_id TEXT NOT NULL, {_uint_column('utc_ns')}, {_uint_column('boottime_ns')}, audit_id TEXT UNIQUE NOT NULL REFERENCES audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES outbox(outbox_id))",
    f"CREATE TABLE inbox (event_id TEXT PRIMARY KEY REFERENCES receipt_fixtures(event_id), operation_id TEXT NOT NULL REFERENCES operations(operation_id), source TEXT NOT NULL, run_id TEXT NOT NULL, source_event_id TEXT NOT NULL, {_uint_column('sequence')}, document TEXT NOT NULL, digest TEXT NOT NULL, audit_id TEXT UNIQUE NOT NULL REFERENCES audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES outbox(outbox_id), UNIQUE(source,run_id,source_event_id), UNIQUE(source,run_id,sequence), CHECK(sequence>0))",
    f"CREATE TABLE cursors (source TEXT NOT NULL, run_id TEXT NOT NULL, operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), {_uint_column('sequence')}, event_id TEXT UNIQUE NOT NULL REFERENCES inbox(event_id), PRIMARY KEY(source,run_id), CHECK(sequence>0))",
    "CREATE TABLE acks (ack_id TEXT PRIMARY KEY, outbox_id TEXT UNIQUE NOT NULL REFERENCES outbox(outbox_id))",
    "CREATE TABLE settlement_fixtures (settlement_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    f"CREATE TABLE settlements (settlement_id TEXT PRIMARY KEY REFERENCES settlement_fixtures(settlement_id), operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), receipt_event_id TEXT UNIQUE NOT NULL REFERENCES inbox(event_id), document TEXT NOT NULL, digest TEXT NOT NULL, outcome TEXT NOT NULL CHECK(outcome IN ('settled','overrun')), {_uint_column('ordinal')} UNIQUE CHECK(ordinal>0), audit_id TEXT UNIQUE NOT NULL REFERENCES audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES outbox(outbox_id))",
    "CREATE TABLE pool_blocks (pool_id TEXT PRIMARY KEY, settlement_id TEXT UNIQUE NOT NULL REFERENCES settlements(settlement_id))",
    "CREATE TABLE principals (principal_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    f"CREATE TABLE decisions (decision_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL, {_uint_column('current_generation')}, {_bool_column('revoked')}, revocation_id TEXT UNIQUE REFERENCES revocations(command_id), CHECK((revoked=0 AND revocation_id IS NULL) OR (revoked=1 AND revocation_id IS NOT NULL)))",
    "CREATE TABLE capabilities (capability_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE revocation_fixtures (command_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE consent_audit (event_id TEXT PRIMARY KEY, decision_id TEXT UNIQUE NOT NULL REFERENCES decisions(decision_id), event TEXT NOT NULL)",
    "CREATE TABLE consent_outbox (outbox_id TEXT PRIMARY KEY, decision_id TEXT UNIQUE NOT NULL REFERENCES decisions(decision_id), event TEXT NOT NULL)",
    f"CREATE TABLE revocations (command_id TEXT PRIMARY KEY REFERENCES revocation_fixtures(command_id), decision_id TEXT UNIQUE NOT NULL REFERENCES decisions(decision_id), document TEXT NOT NULL, digest TEXT NOT NULL, {_uint_column('generation')}, boot_id TEXT NOT NULL, {_uint_column('utc_ns')}, {_uint_column('boottime_ns')}, {_bool_column('trusted')}, audit_id TEXT UNIQUE NOT NULL REFERENCES consent_audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES consent_outbox(outbox_id))",
    "CREATE TABLE quota_policies (policy_id TEXT PRIMARY KEY, pool_id TEXT UNIQUE NOT NULL, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE quota_observations (observation_id TEXT PRIMARY KEY, window_id TEXT UNIQUE NOT NULL, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE quota_requests (request_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE broker_requests (broker_request_id TEXT PRIMARY KEY, admission_id TEXT UNIQUE NOT NULL, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE broker_audit (event_id TEXT PRIMARY KEY, broker_request_id TEXT UNIQUE NOT NULL REFERENCES broker_requests(broker_request_id), event TEXT NOT NULL)",
    "CREATE TABLE broker_outbox (outbox_id TEXT PRIMARY KEY, broker_request_id TEXT UNIQUE NOT NULL REFERENCES broker_requests(broker_request_id), event TEXT NOT NULL, delivery_status TEXT NOT NULL CHECK(delivery_status='pending'))",
    "CREATE TABLE broker_decisions (broker_request_id TEXT PRIMARY KEY REFERENCES broker_requests(broker_request_id), request_digest TEXT NOT NULL, response TEXT NOT NULL, evidence TEXT NOT NULL, prepared_operation_id TEXT UNIQUE REFERENCES operations(operation_id), admission_id TEXT UNIQUE REFERENCES admissions(admission_id), broker_audit_id TEXT UNIQUE NOT NULL REFERENCES broker_audit(event_id), broker_outbox_id TEXT UNIQUE NOT NULL REFERENCES broker_outbox(outbox_id))",
    "CREATE TABLE broker_capability_uses (capability_id TEXT PRIMARY KEY REFERENCES capabilities(capability_id), broker_request_id TEXT UNIQUE NOT NULL REFERENCES broker_decisions(broker_request_id), operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id))",
    "CREATE TABLE broker_claim_audit (event_id TEXT PRIMARY KEY, broker_request_id TEXT UNIQUE NOT NULL REFERENCES broker_decisions(broker_request_id), event TEXT NOT NULL)",
    "CREATE TABLE broker_claim_outbox (outbox_id TEXT PRIMARY KEY, broker_request_id TEXT UNIQUE NOT NULL REFERENCES broker_decisions(broker_request_id), event TEXT NOT NULL, delivery_status TEXT NOT NULL CHECK(delivery_status='pending'))",
    "CREATE TABLE broker_claim_decisions (broker_request_id TEXT PRIMARY KEY REFERENCES broker_decisions(broker_request_id), operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), claim_id TEXT UNIQUE NOT NULL, request_digest TEXT NOT NULL, response TEXT NOT NULL, evidence TEXT NOT NULL, wp1_claim_id TEXT UNIQUE REFERENCES claims(claim_id), broker_audit_id TEXT UNIQUE NOT NULL REFERENCES broker_claim_audit(event_id), broker_outbox_id TEXT UNIQUE NOT NULL REFERENCES broker_claim_outbox(outbox_id))",
    "CREATE TABLE worker_specs (spec_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE worker_bindings (binding_id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL, ownership_token TEXT UNIQUE NOT NULL, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE broker_frame_fixtures (binding_id TEXT NOT NULL, request_id TEXT NOT NULL, document TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(binding_id,request_id))",
    "CREATE TABLE worker_audit (event_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, event_type TEXT NOT NULL CHECK(event_type IN ('worker.bound','broker.response-prepared','broker.denied')), event TEXT NOT NULL, UNIQUE(session_id,event_type))",
    "CREATE TABLE worker_outbox (outbox_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, event_type TEXT NOT NULL CHECK(event_type IN ('worker.bound','broker.response-prepared','broker.denied')), event TEXT NOT NULL, delivery_status TEXT NOT NULL CHECK(delivery_status='pending'), UNIQUE(session_id,event_type))",
    f"CREATE TABLE worker_sessions (session_id TEXT PRIMARY KEY, binding_id TEXT UNIQUE NOT NULL REFERENCES worker_bindings(binding_id), operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), spec_id TEXT NOT NULL REFERENCES worker_specs(spec_id), broker_request_id TEXT NOT NULL REFERENCES broker_claim_decisions(broker_request_id), claim_id TEXT NOT NULL REFERENCES claims(claim_id), ownership_token TEXT UNIQUE NOT NULL, binding_digest TEXT NOT NULL, spec_digest TEXT NOT NULL, boot_id TEXT NOT NULL, {_uint_column('utc_ns')}, {_uint_column('boottime_ns')}, {_uint_column('generation')}, {_uint_column('security_epoch')}, audit_id TEXT UNIQUE NOT NULL REFERENCES worker_audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES worker_outbox(outbox_id), {_bool_column('closed')})",
    f"CREATE TABLE broker_frame_decisions (session_id TEXT PRIMARY KEY REFERENCES worker_sessions(session_id), {_uint_column('frame_size')}, frame_digest TEXT, request_id TEXT, outcome TEXT NOT NULL CHECK(outcome IN ('prepared','denied')), reason TEXT, response_digest TEXT, response_size INTEGER CHECK(response_size IS NULL OR (typeof(response_size)='integer' AND response_size>0)), boot_id TEXT NOT NULL, {_uint_column('utc_ns')}, {_uint_column('boottime_ns')}, {_bool_column('trusted')}, audit_id TEXT UNIQUE NOT NULL REFERENCES worker_audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES worker_outbox(outbox_id))",
    "CREATE TABLE watchdog_configs (config_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE watch_run_fixtures (run_id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL, document TEXT NOT NULL, digest TEXT NOT NULL)",
    "CREATE TABLE watch_event_fixtures (event_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES watch_run_fixtures(run_id), document TEXT NOT NULL, digest TEXT NOT NULL)",
    f"CREATE TABLE watch_runs (run_id TEXT PRIMARY KEY REFERENCES watch_run_fixtures(run_id), config_digest TEXT NOT NULL, original_claim_clock TEXT NOT NULL, registered_clock TEXT NOT NULL, registration_stop_id TEXT UNIQUE REFERENCES watch_stops(stop_id), last_contact_clock TEXT NOT NULL, pause_clock TEXT, {_uint_column('lease_generation')}, {_uint_column('current_generation')}, {_uint_column('security_epoch')}, {_bool_column('fenced')}, stop_id TEXT UNIQUE REFERENCES watch_stops(stop_id), logical_state TEXT NOT NULL CHECK(logical_state IN ('tracking','paused','failed','sleep-requested','stop-required')), {_bool_column('checkpoint_required')}, checkpoint_ref TEXT CHECK(checkpoint_ref IS NULL))",
    f"CREATE TABLE watch_events (event_id TEXT PRIMARY KEY REFERENCES watch_event_fixtures(event_id), run_id TEXT NOT NULL REFERENCES watch_runs(run_id), {_uint_column('ordinal')} CHECK(ordinal>0), document TEXT NOT NULL, digest TEXT NOT NULL, observed_clock TEXT NOT NULL, UNIQUE(run_id,ordinal))",
    "CREATE TABLE watch_audit (event_id TEXT PRIMARY KEY, run_id TEXT UNIQUE NOT NULL REFERENCES watch_runs(run_id), event TEXT NOT NULL)",
    "CREATE TABLE watch_outbox (outbox_id TEXT PRIMARY KEY, run_id TEXT UNIQUE NOT NULL REFERENCES watch_runs(run_id), event TEXT NOT NULL, delivery_status TEXT NOT NULL CHECK(delivery_status='pending'))",
    f"CREATE TABLE watch_stops (stop_id TEXT PRIMARY KEY, run_id TEXT UNIQUE NOT NULL REFERENCES watch_runs(run_id), event TEXT NOT NULL, consent_state TEXT, rejected_event TEXT, {_bool_column('at_registration')}, audit_id TEXT UNIQUE NOT NULL REFERENCES watch_audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES watch_outbox(outbox_id), security_incident_id TEXT REFERENCES security_incidents(incident_id))",
    "CREATE TABLE security_incident_fixtures (incident_id TEXT PRIMARY KEY, document TEXT NOT NULL, digest TEXT NOT NULL)",
    f"CREATE TABLE security_history (singleton INTEGER PRIMARY KEY CHECK(singleton=1), {_uint_column('initial_epoch')}, {_bool_column('initial_locked')}, initial_clock TEXT NOT NULL, {_uint_column('head_seq')}, head_incident_id TEXT UNIQUE REFERENCES security_incidents(incident_id))",
    f"CREATE TABLE security_incidents (incident_id TEXT PRIMARY KEY REFERENCES security_incident_fixtures(incident_id), {_uint_column('ordinal')} UNIQUE CHECK(ordinal>0 AND ordinal<={MAX_ROWS}), prev_incident_id TEXT REFERENCES security_incidents(incident_id), document TEXT NOT NULL, digest TEXT NOT NULL, {_uint_column('previous_epoch')}, {_uint_column('security_epoch')}, trigger_clock TEXT NOT NULL, manifest_document TEXT, manifest_digest TEXT, response TEXT NOT NULL, event TEXT NOT NULL, audit_id TEXT UNIQUE NOT NULL REFERENCES security_audit(event_id), outbox_id TEXT UNIQUE NOT NULL REFERENCES security_outbox(outbox_id))",
    "CREATE TABLE security_audit (event_id TEXT PRIMARY KEY, incident_id TEXT UNIQUE NOT NULL REFERENCES security_incidents(incident_id) DEFERRABLE INITIALLY DEFERRED, event TEXT NOT NULL)",
    "CREATE TABLE security_outbox (outbox_id TEXT PRIMARY KEY, incident_id TEXT UNIQUE NOT NULL REFERENCES security_incidents(incident_id) DEFERRABLE INITIALLY DEFERRED, event TEXT NOT NULL, delivery_status TEXT NOT NULL CHECK(delivery_status='pending'))",
)


def _require(condition):
    if not condition:
        raise LedgerRejected("offline ledger rejected")


def _id(value):
    _require(type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", value))


def _ascii(value, size=128):
    _require(type(value) is str and 0 < len(value) <= size and all(32 <= ord(c) <= 126 for c in value))


def _integer(value):
    _require(type(value) is int and 0 <= value <= MAX_INT)


def _hex(value, sizes):
    _require(type(value) is str and len(value) in sizes and re.fullmatch(r"[0-9a-f]+", value))


def _boolean(value):
    _require(type(value) is bool)


def _tuple(value, cls, *, nonempty=False):
    _require(type(value) is tuple and int(nonempty) <= len(value) <= MAX_ROWS)
    _require(all(type(x) is cls for x in value))


def _clock(sample):
    _require(type(sample) is ClockSample)
    _id(sample.boot_id)
    _integer(sample.utc_ns)
    _integer(sample.boottime_ns)


def _window(window):
    _id(window.window_id)
    _id(window.pool_id)
    _require(type(window.unit) is str and window.unit in {"tokens", "microdollars", "count"})
    for value in (window.cap, window.spent, window.worker_spent, window.manager_reserve,
                  window.start_utc_ns, window.end_utc_ns):
        _integer(value)
    _require(window.worker_spent <= window.spent and window.manager_reserve <= window.cap
             and window.start_utc_ns < window.end_utc_ns)


def _intent(intent):
    _require(type(intent) is DispatchIntent)
    for field in ("operation_id", "idempotency_key", "project_id", "task_id", "attempt_id", "run_id",
                  "worker_id", "actor_id", "pool_id"):
        _id(getattr(intent, field))
    _require(type(intent.role) is str and intent.role in ROLES)
    for value in (intent.base_commit, intent.candidate_commit):
        _hex(value, (40, 64))
    _require(len(intent.base_commit) == len(intent.candidate_commit))
    for value in (intent.test_digest, intent.payload_digest):
        _hex(value, (64,))
    for value in (intent.requirement_revision, intent.acceptance_revision, intent.consent_revision, intent.policy_revision):
        _ascii(value)
    _require(intent.requirement_revision == intent.acceptance_revision == REVISION)
    _integer(intent.lease_generation)
    _integer(intent.security_epoch)
    _ascii(intent.target_ref, 512)
    _tuple(intent.bounds, ReservationBound, nonempty=True)
    for bound in intent.bounds:
        _id(bound.window_id)
        _integer(bound.amount)
    _require(len({b.window_id for b in intent.bounds}) == len(intent.bounds))


def _admission(admission):
    _id(admission.admission_id)
    _intent(admission.intent)
    _id(admission.boot_id)
    for x in (admission.expires_utc_ns, admission.expires_boottime_ns, admission.current_generation):
        _integer(x)
    _boolean(admission.revoked)


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _document(intent):
    return _json(asdict(intent))


def _decode_intent(document):
    _require(type(document) is str and len(document) <= MAX_STATE)
    data = json.loads(document)
    _require(type(data) is dict and type(data.get("bounds")) is list and len(data["bounds"]) <= MAX_ROWS)
    data["bounds"] = tuple(ReservationBound(**b) for b in data["bounds"])
    intent = DispatchIntent(**data)
    _intent(intent)
    _require(_document(intent) == document)
    return intent


def _offline_receipt(r):
    _require(type(r) is OfflineReceipt)
    for key in ("event_id", "source_event_id", "source", "operation_id", "project_id", "task_id",
                "attempt_id", "run_id", "boot_id"):
        _id(getattr(r, key))
    for key in ("sequence", "lease_generation", "security_epoch", "observed_utc_ns", "observed_boottime_ns"):
        _integer(getattr(r, key))
    _require(r.sequence > 0)
    _ascii(r.consent_revision)
    _ascii(r.policy_revision)
    if r.external_ref is not None:
        _id(r.external_ref)
    _require(type(r.outcome) is str and r.outcome in OUTCOMES)
    _hex(r.evidence_digest, (64,))


def _decode_receipt(document):
    _require(type(document) is str and len(document) <= 4096)
    data = json.loads(document)
    _require(type(data) is dict)
    r = OfflineReceipt(**data)
    _offline_receipt(r)
    _require(_json(asdict(r)) == document)
    return r


def _digest(document):
    return hashlib.sha256(document.encode()).hexdigest()


def _offline_settlement(s):
    _require(type(s) is OfflineSettlement)
    for key in ("settlement_id", "operation_id", "receipt_event_id"):
        _id(getattr(s, key))
    _hex(s.evidence_digest, (64,))
    _tuple(s.usage, ReservationBound, nonempty=True)
    for bound in s.usage:
        _id(bound.window_id)
        _integer(bound.amount)
    _require(len({b.window_id for b in s.usage}) == len(s.usage))


def _decode_settlement(document):
    _require(type(document) is str and len(document) <= MAX_STATE)
    data = json.loads(document)
    _require(type(data) is dict and type(data.get("usage")) is list and len(data["usage"]) <= MAX_ROWS)
    data["usage"] = tuple(ReservationBound(**b) for b in data["usage"])
    s = OfflineSettlement(**data)
    _offline_settlement(s)
    _require(_json(asdict(s)) == document)
    return s


def _principal(value):
    _require(type(value) is OfflinePrincipal)
    for name in ("principal_id", "project_id", "task_id", "attempt_id", "run_id", "worker_id", "actor_id", "provider_id", "model_id"):
        _id(getattr(value, name))
    _require(type(value.role) is str and value.role in ROLES)


def _effect(value):
    _require(type(value) is OfflineEffect)
    _require(type(value.channel) is str and value.channel in EFFECT_CHANNELS)
    _require(type(value.risk) is str and value.risk in {"low", "high"})
    for name in ("operation", "target_id", "resource_id", "purpose", "data_class", "destination_id"):
        _id(getattr(value, name))
    _hex(value.impact_digest, (64,))


def _consent_intent(value):
    _id(value.principal_id)
    _intent(value.intent)
    _effect(value.effect)


def _consent_lease(value):
    _consent_intent(value)
    _id(value.boot_id)
    for field in ("expires_utc_ns", "expires_boottime_ns", "generation", "security_epoch"):
        _integer(getattr(value, field))


def _decision(value):
    _require(type(value) is OfflineConsentDecision)
    _id(value.decision_id)
    _id(value.grantor_id)
    _consent_lease(value)
    _require(type(value.decision) is str and value.decision in {"Allowed", "Denied", "Pending"})
    _tuple(value.allowed_layers, str)
    _require(len(value.allowed_layers) <= len(CONSENT_LAYERS) and len(set(value.allowed_layers)) == len(value.allowed_layers)
             and set(value.allowed_layers) <= CONSENT_LAYERS)


def _capability(value):
    _require(type(value) is OfflineCapability)
    _id(value.capability_id)
    _id(value.decision_id)
    _consent_lease(value)
    _boolean(value.single_use)
    _boolean(value.delegable)


def _consent_request(value):
    _require(type(value) is OfflineConsentRequest)
    for name in ("request_id", "capability_id", "provider_id", "model_id"):
        _id(getattr(value, name))
    _consent_intent(value)


def _revocation(value):
    _require(type(value) is OfflineRevocation)
    for name in ("command_id", "decision_id", "grantor_id"):
        _id(getattr(value, name))
    _integer(value.expected_generation)
    _hex(value.evidence_digest, (64,))


CONSENT_FIXTURES = (("principals", "principal_id", OfflinePrincipal, _principal),
                    ("decisions", "decision_id", OfflineConsentDecision, _decision),
                    ("capabilities", "capability_id", OfflineCapability, _capability),
                    ("revocation_fixtures", "command_id", OfflineRevocation, _revocation))


def _decode_consent(document, cls, validate):
    _require(type(document) is str and len(document) <= MAX_STATE)
    d = json.loads(document)
    _require(type(d) is dict)
    if cls in (OfflineConsentDecision, OfflineCapability, OfflineConsentRequest):
        d["intent"] = _decode_intent(_json(d["intent"]))
        d["effect"] = OfflineEffect(**d["effect"])
    if cls is OfflineConsentDecision:
        _require(type(d.get("allowed_layers")) is list)
        d["allowed_layers"] = tuple(d["allowed_layers"])
    value = cls(**d)
    validate(value)
    _require(_json(asdict(value)) == document)
    return value


def _revocation_event(revocation, decision, row):
    return {**asdict(revocation), "event_id": row["audit_id"], "event_type": "consent.revoked",
            "notification_required": True, "generation": row["generation"], "revoked": True,
            "boot_id": row["boot_id"], "utc_ns": row["utc_ns"], "boottime_ns": row["boottime_ns"],
            "trusted": bool(row["trusted"]), "principal_id": decision.principal_id,
            "decision": decision.decision, "intent": asdict(decision.intent), "effect": asdict(decision.effect)}


def _revocation_response(row, status):
    return {"status": status, "command_id": row["command_id"], "decision_id": row["decision_id"],
            "generation": row["generation"], "audit_id": row["audit_id"], "outbox_id": row["outbox_id"],
            "dispatch_allowed": False}


def _quota_policy(value):
    _require(type(value) is OfflineQuotaPolicy)
    for field in ("policy_id", "pool_id", "provider_id", "model_id", "source_id"):
        _id(getattr(value, field))
    _ascii(value.policy_revision)
    _require(type(value.mode) is str and value.mode == "limited" and type(value.timezone) is str and value.timezone == "UTC")
    _boolean(value.allow_extra_paid_api)
    _require(not value.allow_extra_paid_api)
    _tuple(value.required_limits, str, nonempty=True)
    for field in value.required_limits:
        _id(field)
    _require(len(set(value.required_limits)) == len(value.required_limits))


def _quota_observation(value):
    _require(type(value) is OfflineQuotaObservation)
    for field in ("observation_id", "window_id", "limit_id", "pool_id", "provider_id", "model_id", "source_id", "boot_id", "reset_epoch"):
        _id(getattr(value, field))
    _require(type(value.kind) is str and value.kind in {"daily", "weekly", "five-hour", "provider-specific", "money"})
    _require(type(value.unit) is str and value.unit in {"tokens", "count", "microdollars"})
    _require(value.kind != "money" or value.unit == "microdollars")
    _require(type(value.quality) is str and value.quality in {"measured", "estimated", "unknown"})
    for field in ("cap", "spent", "worker_spent"):
        amount = getattr(value, field)
        if amount is not None:
            _integer(amount)
    _require(value.spent is None or value.worker_spent is None or value.worker_spent <= value.spent)
    for field in ("observed_utc_ns", "observed_boottime_ns", "expires_utc_ns", "expires_boottime_ns", "start_utc_ns", "end_utc_ns"):
        _integer(getattr(value, field))
    _require(value.start_utc_ns < value.end_utc_ns and value.observed_utc_ns <= value.expires_utc_ns
             and value.observed_boottime_ns <= value.expires_boottime_ns)
    if value.kind == "daily":
        _id(value.basis_window_id)
        _require(value.start_utc_ns + DAY_NS <= MAX_INT)
    else:
        _require(value.basis_window_id is None)


def _quota_request(value):
    _require(type(value) is OfflineQuotaRequest)
    for field in ("request_id", "policy_id", "provider_id", "model_id"):
        _id(getattr(value, field))
    _intent(value.intent)
    _boolean(value.requires_extra_paid_api)


QUOTA_FIXTURES = (("quota_policies", "policy_id", "pool_id", OfflineQuotaPolicy, _quota_policy),
                  ("quota_observations", "observation_id", "window_id", OfflineQuotaObservation, _quota_observation),
                  ("quota_requests", "request_id", None, OfflineQuotaRequest, _quota_request))


def _decode_quota(document, cls, validate):
    _require(type(document) is str and len(document) <= MAX_STATE)
    d = json.loads(document)
    _require(type(d) is dict)
    if cls is OfflineQuotaPolicy:
        _require(type(d.get("required_limits")) is list)
        d["required_limits"] = tuple(d["required_limits"])
    elif cls is OfflineQuotaRequest:
        d["intent"] = _decode_intent(_json(d["intent"]))
    value = cls(**d)
    validate(value)
    _require(_json(asdict(value)) == document)
    return value


def _quota_freshness(observation, clock):
    if observation.quality == "unknown" or None in (observation.cap, observation.spent, observation.worker_spent):
        return "unknown"
    if (observation.quality != "measured" or clock is None or not clock["trusted"] or observation.boot_id != clock["boot_id"]
            or not observation.observed_utc_ns <= clock["utc_ns"] < observation.expires_utc_ns
            or not observation.observed_boottime_ns <= clock["boottime_ns"] < observation.expires_boottime_ns):
        return "stale"
    return "fresh"


def _quota_window_matches(observation, window, policy):
    return (window is not None and observation.quality == "measured"
            and None not in (observation.cap, observation.spent, observation.worker_spent)
            and observation.start_utc_ns <= observation.observed_utc_ns < observation.end_utc_ns
            and (observation.pool_id, observation.provider_id, observation.model_id, observation.source_id)
            == (policy.pool_id, policy.provider_id, policy.model_id, policy.source_id)
            and (observation.window_id, observation.pool_id, observation.unit, observation.cap,
                 observation.spent, observation.worker_spent, observation.start_utc_ns, observation.end_utc_ns)
            == tuple(window[field] for field in ("window_id", "pool_id", "unit", "cap", "spent", "worker_spent", "start_utc_ns", "end_utc_ns")))


def _quota_periods_consistent(observations):
    groups = {}
    for obs in observations:
        groups.setdefault(obs.limit_id, []).append(obs)
    for group in groups.values():
        first = group[0]
        key = (first.provider_id, first.model_id, first.kind, first.unit, first.source_id)
        if any((o.provider_id, o.model_id, o.kind, o.unit, o.source_id) != key for o in group):
            return False
        if len({o.reset_epoch for o in group}) != len(group):
            return False
        periods = sorted(group, key=lambda o: o.start_utc_ns)
        if any(a.end_utc_ns > b.start_utc_ns for a, b in zip(periods, periods[1:])):
            return False
    return True


def _quota_daily_matches(obs, by_window, windows, policy, clock):
    basis = by_window.get(obs.basis_window_id)
    return (basis is not None and basis.window_id != obs.window_id and basis.kind == "weekly"
            and basis.limit_id in policy.required_limits and basis.unit == obs.unit
            and _quota_window_matches(basis, windows.get(basis.window_id), policy)
            and basis.boot_id == obs.boot_id == clock["boot_id"]
            and basis.start_utc_ns <= obs.start_utc_ns < basis.end_utc_ns
            and obs.start_utc_ns % DAY_NS == 0 and obs.end_utc_ns == obs.start_utc_ns + DAY_NS
            and obs.start_utc_ns <= obs.observed_utc_ns < obs.end_utc_ns
            and basis.observed_utc_ns <= obs.start_utc_ns < basis.expires_utc_ns
            and basis.observed_boottime_ns <= obs.observed_boottime_ns < basis.expires_boottime_ns
            and obs.cap == basis.cap // 7)


def _validate_quota(rows):
    total_bounds = 0
    for table, key, secondary, cls, validate in QUOTA_FIXTURES:
        for row in rows[table]:
            value = _decode_quota(row["document"], cls, validate)
            _require(getattr(value, key) == row[key] and _digest(row["document"]) == row["digest"])
            if secondary is not None:
                _require(getattr(value, secondary) == row[secondary])
            if cls is OfflineQuotaRequest:
                total_bounds += len(value.intent.bounds)
                _require(total_bounds <= MAX_ROWS)


def _broker_request(value):
    _require(type(value) is OfflineBrokerRequest)
    _id(value.broker_request_id)
    _consent_request(value.consent_request)
    _quota_request(value.quota_request)


def _decode_broker(document):
    _require(type(document) is str and len(document) <= MAX_STATE)
    d = json.loads(document)
    _require(type(d) is dict)
    d["consent_request"] = _decode_consent(_json(d["consent_request"]), OfflineConsentRequest, _consent_request)
    d["quota_request"] = _decode_quota(_json(d["quota_request"]), OfflineQuotaRequest, _quota_request)
    value = OfflineBrokerRequest(**d)
    _broker_request(value)
    _require(_json(asdict(value)) == document)
    return value


def _broker_admission(document):
    return _digest("gam-offline-broker-admission-v1:" + document)


def _broker_intents(request):
    return (request.consent_request.intent, request.quota_request.intent)


def _broker_identity(request):
    c, q = request.consent_request, request.quota_request
    return c.intent == q.intent and c.provider_id == q.provider_id and c.model_id == q.model_id


def _broker_scope(requests):
    """All fixture scopes, not merely authorized or prepared requests."""
    tasks, ops, runs, admissions = set(), set(), set(), set()
    for req in requests:
        aid = _broker_admission(_json(asdict(req)))
        _require(aid not in admissions)
        admissions.add(aid)
        for i in _broker_intents(req):
            tasks.add((i.project_id, i.task_id))
            ops.add(i.operation_id)
            runs.add(i.run_id)
    return tasks, ops, runs, admissions


def _broker_overlap(scope, intent, admission_id):
    tasks, ops, runs, admissions = scope
    return ((intent.project_id, intent.task_id) in tasks or intent.operation_id in ops
            or intent.run_id in runs or admission_id in admissions)


def _broker_scope_from_db(con):
    return _broker_scope(_decode_broker(r[0]) for r in con.execute("SELECT document FROM broker_requests"))


def _broker_result(request):
    return {"status": "denied", "outcome": "denied", "broker_request_id": request.broker_request_id,
            "operation_id": request.consent_request.intent.operation_id, "admission_id": None,
            "capability_id": request.consent_request.capability_id, "reservation_ids": [], "outbox_ids": [],
            "warning_window_ids": [], "audit_id": None, "broker_audit_id": None, "broker_outbox_id": None,
            "reason": None, "dispatch_allowed": False}


def _broker_evidence(con):
    clock = con.execute("SELECT * FROM clock").fetchone()
    security = con.execute("SELECT epoch FROM security").fetchone()
    return {"clock": {"boot_id": clock["boot_id"], "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"],
                      "trusted": bool(clock["trusted"])} if clock else None,
            "security_epoch": security[0] if security else None, "current_generation": None,
            "principal_digest": None, "decision_digest": None, "capability_digest": None,
            "quota_request_digest": None, "policy_digest": None, "windows": []}


def _broker_event(result, evidence):
    kind = "broker.prepared" if result["outcome"] == "prepared" else (
        "broker.pause-required" if result["reason"] == "quota-denied" else "broker.denied")
    return {"event_id": result["broker_audit_id"], "broker_request_id": result["broker_request_id"],
            "event_type": kind, "notification_required": True, "result": result, "evidence": evidence}


def _broker_claim_result(request, claim_id):
    return {"status": "denied", "outcome": "denied", "broker_request_id": request.broker_request_id,
            "operation_id": request.consent_request.intent.operation_id, "claim_id": claim_id,
            "audit_id": None, "outbox_id": None, "broker_audit_id": None, "broker_outbox_id": None,
            "warning_window_ids": [], "reason": None, "dispatch_allowed": False}


def _broker_claim_event(result, evidence):
    kind = "broker.claimed" if result["outcome"] == "claimed" else (
        "broker.pause-required" if result["reason"] == "quota-denied" else "broker.claim-denied")
    return {"event_id": result["broker_audit_id"], "broker_request_id": result["broker_request_id"],
            "event_type": kind, "notification_required": True, "result": result, "evidence": evidence}


def _worker_spec(value):
    _require(type(value) is OfflineWorkerSpec)
    _id(value.spec_id)
    for field in ("image_digest", "tree_digest", "fixture_digest"):
        _hex(getattr(value, field), (64,))
    _hex(value.candidate_commit, (40, 64))
    limits = {"cpu_millis": 1000, "memory_bytes": 256 * 1024**2, "pids_limit": 64,
              "scratch_bytes": 16 * 1024**2, "scratch_inodes": 1024, "wall_ns": 60 * 10**9,
              "idle_ns": 60 * 10**9, "max_frame_bytes": MAX_FRAME, "max_response_bytes": MAX_FRAME,
              "max_input_bytes": 1024**2, "max_output_bytes": 1024**2, "max_requests": 1}
    for key, cap in limits.items():
        number = getattr(value, key)
        _integer(number)
        _require(0 < number <= cap)
    _require(value.idle_ns <= value.wall_ns)


def _worker_binding(value):
    _require(type(value) is OfflineWorkerBinding)
    for field in ("binding_id", "spec_id", "broker_request_id", "operation_id", "claim_id", "ownership_token"):
        _id(getattr(value, field))


def _broker_message(value):
    _require(type(value) is OfflineBrokerMessage)
    _id(value.request_id)
    _effect(value.effect)
    _hex(value.payload_digest, (64,))


def _frame_fixture(value):
    _require(type(value) is OfflineBrokerFrameFixture)
    _id(value.binding_id)
    _broker_message(value.message)
    _ascii(value.response_text, MAX_FRAME)
    _hex(value.response_digest, (64,))
    _require(_digest(value.response_text) == value.response_digest)


def _decode_worker(document, cls, validate):
    _require(type(document) is str and len(document) <= MAX_STATE)
    data = json.loads(document)
    _require(type(data) is dict)
    if cls is OfflineBrokerMessage:
        data["effect"] = OfflineEffect(**data["effect"])
    elif cls is OfflineBrokerFrameFixture:
        data["message"] = _decode_worker(_json(data["message"]), OfflineBrokerMessage, _broker_message)
    value = cls(**data)
    validate(value)
    _require(_json(asdict(value)) == document)
    return value


def encode_offline_broker_frame(message: OfflineBrokerMessage) -> bytes:
    """Pure synthetic framing helper; no I/O or transport authority."""
    _broker_message(message)
    payload = _json(asdict(message)).encode("utf-8")
    _require(len(payload) + 4 <= MAX_FRAME)
    return len(payload).to_bytes(4, "big") + payload


def _decode_frame(frame):
    _require(len(frame) >= 4 and int.from_bytes(frame[:4], "big") == len(frame) - 4)
    return _decode_worker(frame[4:].decode("utf-8"), OfflineBrokerMessage, _broker_message)


def _worker_session_id(document):
    return _digest("gam-offline-worker-session-v1:" + document)


def _worker_allow(effect):
    return WORKER_EFFECTS.get(effect.channel) == effect.operation


def _worker_ownership():
    return {"source": "offline-synthetic", "container_id": None, "host_pid": None,
            "pid_starttime": None, "cgroup": None, "verified": False}


def _worker_desired_policy():
    return {"checkout_mount": "read-only-rprivate", "fixture_mount": "read-only-rprivate",
            "scratch": "private-tmpfs-nosuid-nodev-noexec", "host_rw_bind": False,
            "fixture": "fixed-benign-deterministic", "uid": 65532, "rootfs_read_only": True,
            "capabilities": [], "no_new_privileges": True, "seccomp_required": True,
            "private_namespaces": ["pid", "ipc", "uts", "net", "cgroup"], "network": "none",
            "host_sockets": False, "environment_secrets": False}


def _worker_actual_evidence():
    return {"image": "not_run", "checkout": "not_run", "uid": "not_run", "cgroup": "not_run", "stop": "not_run"}


def _worker_open_result(binding_id, row=None, status="denied"):
    return {"status": status, "binding_id": binding_id, "session_id": row["session_id"] if row else None,
            "audit_id": row["audit_id"] if row else None, "outbox_id": row["outbox_id"] if row else None,
            "actual_runtime_verified": False, "dispatch_allowed": False}


def _frame_result(session_id, row=None, *, status="denied", response=None):
    return {"status": status, "session_id": session_id, "request_id": row["request_id"] if row else None,
            "audit_id": row["audit_id"] if row else None, "outbox_id": row["outbox_id"] if row else None,
            "response": response, "reason": row["reason"] if row else None,
            "delivery": "unknown" if row and row["outcome"] == "prepared" else "none", "dispatch_allowed": False}


def _worker_bound_event(row):
    return {"event_id": row["audit_id"], "session_id": row["session_id"], "event_type": "worker.bound",
            "notification_required": True, "binding_id": row["binding_id"], "operation_id": row["operation_id"],
            "spec_id": row["spec_id"], "broker_request_id": row["broker_request_id"], "claim_id": row["claim_id"],
            "binding_digest": row["binding_digest"], "spec_digest": row["spec_digest"],
            "boot_id": row["boot_id"], "utc_ns": row["utc_ns"], "boottime_ns": row["boottime_ns"],
            "generation": row["generation"], "security_epoch": row["security_epoch"],
            "actual_runtime_verified": False, "dispatch_allowed": False}


def _worker_frame_event(session, row):
    return {"event_id": row["audit_id"], "session_id": row["session_id"],
            "event_type": "broker.response-prepared" if row["outcome"] == "prepared" else "broker.denied",
            "notification_required": True, "binding_id": session["binding_id"], "operation_id": session["operation_id"],
            "request_id": row["request_id"], "frame_size": row["frame_size"], "frame_digest": row["frame_digest"],
            "outcome": row["outcome"], "reason": row["reason"], "response_digest": row["response_digest"],
            "response_size": row["response_size"], "boot_id": row["boot_id"], "utc_ns": row["utc_ns"],
            "boottime_ns": row["boottime_ns"], "trusted": bool(row["trusted"]),
            "delivery": "unknown" if row["outcome"] == "prepared" else "none", "dispatch_allowed": False}


def _watch_config(value):
    _require(type(value) is OfflineWatchdogConfig)
    _id(value.config_id)
    _ascii(value.revision)
    _require(type(value.timezone) is str and value.timezone == "UTC")
    for duration in (value.disconnect_ns, value.pause_ns):
        _integer(duration)
        _require(duration > 0)


def _watch_run(value):
    _require(type(value) is OfflineWatchRun)
    for field in ("run_id", "broker_request_id", "operation_id", "claim_id", "binding_id", "session_id", "config_id", "ownership_token"):
        _id(getattr(value, field))
    _require(type(value.location) is str and value.location in {"local", "remote"})


def _watch_event(value):
    _require(type(value) is OfflineWatchEvent)
    for field in ("event_id", "run_id", "ownership_token"):
        _id(getattr(value, field))
    _integer(value.lease_generation)
    _integer(value.security_epoch)
    _require(type(value.kind) is str and value.kind in {"heartbeat", "pause", "client-closed"})
    _hex(value.evidence_digest, (64,))


def _decode_watch(document, cls, validate):
    _require(type(document) is str and len(document) <= MAX_STATE)
    data = json.loads(document)
    _require(type(data) is dict)
    value = cls(**data)
    validate(value)
    _require(_json(asdict(value)) == document)
    return value


def _watch_seed_links(runs, events, configs, bindings, specs, requests):
    """Validate prospective identities without requiring a claim/session yet."""
    for field in ("run_id", "operation_id", "broker_request_id", "binding_id", "session_id", "ownership_token", "claim_id"):
        _require(len({getattr(r, field) for r in runs}) == len(runs))
    for run in runs:
        binding = bindings.get(run.binding_id)
        request = requests.get(run.broker_request_id)
        _require(binding is not None and binding.spec_id in specs and run.config_id in configs and request is not None)
        _require(_broker_identity(request))
        intent = request.consent_request.intent
        _require((run.broker_request_id, run.operation_id, run.claim_id, run.ownership_token)
                 == (binding.broker_request_id, binding.operation_id, binding.claim_id, binding.ownership_token)
                 and (run.run_id, run.operation_id) == (intent.run_id, intent.operation_id)
                 and run.session_id == _worker_session_id(_json(asdict(binding))))
    names = {r.run_id for r in runs}
    _require(len({e.event_id for e in events}) == len(events) and all(e.run_id in names for e in events))


def _watch_clock(value):
    return {"boot_id": value["boot_id"], "utc_ns": value["utc_ns"], "boottime_ns": value["boottime_ns"], "trusted": bool(value["trusted"])}


def _check_watch_clock(value):
    _require(type(value) is dict and set(value) == {"boot_id", "utc_ns", "boottime_ns", "trusted"})
    _clock(ClockSample(value["boot_id"], value["utc_ns"], value["boottime_ns"]))
    _boolean(value["trusted"])
    return value


def _watch_marker(row):
    result = dict(row)
    for key in ("original_claim_clock", "registered_clock", "last_contact_clock", "pause_clock"):
        doc = result[key]
        if doc is not None:
            value = _check_watch_clock(json.loads(doc))
            _require(_json(value) == doc)
            result[key] = value
    return result


def _watch_time_at_least(clock, origin):
    return (clock["boot_id"] == origin["boot_id"] and clock["utc_ns"] >= origin["utc_ns"]
            and clock["boottime_ns"] >= origin["boottime_ns"])


def _watch_deadline(origin, duration):
    if origin is None or any(origin[k] + duration > MAX_INT for k in ("utc_ns", "boottime_ns")):
        return None
    return {"utc_ns": origin["utc_ns"] + duration, "boottime_ns": origin["boottime_ns"] + duration}


def _watch_clock_bad(marker, config, clock):
    origins = (marker["original_claim_clock"], marker["last_contact_clock"], marker["pause_clock"])
    return (not clock["trusted"] or any(not _watch_time_at_least(clock, t) for t in origins if t is not None)
            or _watch_deadline(marker["last_contact_clock"], config.disconnect_ns) is None
            or (marker["pause_clock"] is not None and _watch_deadline(marker["pause_clock"], config.pause_ns) is None))


def _watch_due(marker, config, clock, consent_valid):
    if _watch_clock_bad(marker, config, clock):
        return "clock-untrusted"
    if not consent_valid:
        return "consent-denied"
    if clock["boottime_ns"] - marker["last_contact_clock"]["boottime_ns"] > config.disconnect_ns:
        return "disconnect"
    pause = marker["pause_clock"]
    if pause is not None and clock["boottime_ns"] - pause["boottime_ns"] > config.pause_ns:
        return "pause"
    return None


def _watch_stop_id(run_id, generation):
    return _digest("gam-offline-watch-stop-v1:" + _json([run_id, generation]))


def _watch_stop_event(run, config, marker, reason, clock, audit_id):
    generation = marker["lease_generation"]
    logical = {"disconnect": "failed", "pause": "sleep-requested", "clock-untrusted": "stop-required", "consent-denied": "stop-required", "security-locked": "stop-required"}[reason]
    return {"event_type": "watchdog.stop-required", "event_id": audit_id, "notification_required": True,
            "run_id": run.run_id, "operation_id": run.operation_id, "claim_id": run.claim_id,
            "binding_id": run.binding_id, "session_id": run.session_id, "config_id": run.config_id,
            "config_digest": marker["config_digest"], "config_revision": config.revision,
            "original_generation": generation, "fenced_generation": min(generation + 1, MAX_INT), "security_epoch": marker["security_epoch"],
            "original_claim_clock": marker["original_claim_clock"], "last_contact_clock": marker["last_contact_clock"],
            "pause_clock": marker["pause_clock"], "trigger_clock": clock, "reason": reason, "logical_state": logical,
            "checkpoint_required": reason == "pause", "checkpoint_ref": None, "stop_id": _watch_stop_id(run.run_id, generation),
            "termination_state": "Unknown", "actual_runtime_verified": False, "dispatch_allowed": False}


def _watch_registration_result(run_id, status="denied", clock=None, stop_id=None):
    return {"status": status, "run_id": run_id, "registered_clock": clock, "stop_id": stop_id,
            "actual_runtime_verified": False, "dispatch_allowed": False}


def _watch_event_result(event, status="denied", clock=None, stop_id=None):
    return {"status": status, "event_id": event.event_id, "run_id": event.run_id, "observed_clock": clock, "stop_id": stop_id,
            "actual_runtime_verified": False, "dispatch_allowed": False}


def _incident(value):
    _require(type(value) is OfflineSecurityIncident)
    _id(value.incident_id)
    _integer(value.expected_epoch)
    _hex(value.evidence_digest, (64,))


INCIDENT_TABLES = ("security_incident_fixtures", "security_history", "security_incidents", "security_audit", "security_outbox")
MANIFEST_PROJECTIONS = (
    ("broker-prepare", "broker_decisions", "broker_request_id", "broker_request_id request_digest response evidence prepared_operation_id admission_id broker_audit_id broker_outbox_id"),
    ("broker-claim", "broker_claim_decisions", "broker_request_id", "broker_request_id operation_id claim_id request_digest response evidence wp1_claim_id broker_audit_id broker_outbox_id"),
    ("worker-bound", "worker_sessions", "session_id", "session_id binding_id operation_id spec_id broker_request_id claim_id ownership_token binding_digest spec_digest boot_id utc_ns boottime_ns generation security_epoch audit_id outbox_id"),
    ("worker-response", "broker_frame_decisions", "session_id", "session_id frame_size frame_digest request_id outcome reason response_digest response_size boot_id utc_ns boottime_ns trusted audit_id outbox_id"),
    ("watch-event", "watch_events", "event_id", "event_id run_id ordinal document digest observed_clock"),
    ("legacy-prepare", "audit", "event_id", "event_id operation_id event"),
    ("legacy-claim", "claims", "claim_id", "claim_id operation_id boot_id utc_ns boottime_ns audit_id outbox_id"),
    ("prelock-watch-stop", "watch_stops", "stop_id", "stop_id run_id event consent_state rejected_event at_registration audit_id outbox_id"),
)


def _security_manifest(rows):
    legacy = {r["operation_id"] for r in rows["operations"] if r["broker_request_id"] is None}
    counts, entries = {}, []
    for kind, table, key, fields in MANIFEST_PROJECTIONS:
        selected = []
        for r in rows[table]:
            if kind == "broker-prepare" and json.loads(r["response"])["outcome"] != "prepared":
                continue
            if kind == "broker-claim" and json.loads(r["response"])["outcome"] != "claimed":
                continue
            if kind == "worker-response" and r["outcome"] != "prepared":
                continue
            if kind.startswith("legacy-") and r["operation_id"] not in legacy:
                continue
            if kind == "legacy-prepare" and json.loads(r["event"])["event_type"] != "dispatch.prepared":
                continue
            if kind == "prelock-watch-stop" and r["security_incident_id"] is not None:
                continue
            selected.append(r)
        counts[kind] = len(selected)
        _require(len(selected) <= MAX_ROWS and len({r[key] for r in selected}) == len(selected))
        for r in selected:
            _id(r[key])
            entries.append((kind, r[key], _digest(_json([r[k] for k in fields.split()]))))
    h = hashlib.sha256(b"gam-offline-prelock-success-v1\n")
    for entry in sorted(entries):
        h.update((_json(entry) + "\n").encode())
    return {"counts": counts, "digest": h.hexdigest()}


def _incident_result(incident_id, status="denied", **values):
    return {"status": status, "incident_id": incident_id, "previous_epoch": None, "security_epoch": None,
            "locked": None, "stop_ids": [], "untracked_claim_ids": [], "audit_id": None, "outbox_id": None,
            "actual_runtime_verified": False, "dispatch_allowed": False, **values}


def _incident_event(row, runs, stops, untracked):
    return {"event_type": "security.locked", "event_id": row["audit_id"], "notification_required": True,
            "incident_id": row["incident_id"], "ordinal": row["ordinal"], "prev_incident_id": row["prev_incident_id"],
            "previous_epoch": row["previous_epoch"], "security_epoch": row["security_epoch"], "locked": True,
            "trigger_clock": json.loads(row["trigger_clock"]), "manifest_digest": row["manifest_digest"],
            "registered_run_ids": runs, "stop_ids": stops, "untracked_claim_ids": untracked,
            "termination_state": "Unknown", "actual_runtime_verified": False, "dispatch_allowed": False}


def _untracked_claims(con):
    return [r[0] for r in con.execute("SELECT c.claim_id FROM claims c WHERE NOT EXISTS (SELECT 1 FROM watch_runs w JOIN watch_run_fixtures f ON f.run_id=w.run_id WHERE f.operation_id=c.operation_id) ORDER BY c.claim_id")]


def _history_clock(document):
    clock = _check_watch_clock(json.loads(document))
    _require(_json(clock) == document)
    return clock


def _historical_epoch(rows, epoch, clock, success=False, reason=None):
    anchor = rows["security_history"][0]
    incidents = sorted(rows["security_incidents"], key=lambda r: r["ordinal"])
    start = _history_clock(anchor["initial_clock"])
    _require(_watch_time_at_least(clock, start))
    if success:
        _require(not anchor["initial_locked"] and epoch == anchor["initial_epoch"]
                 and (not incidents or _watch_time_at_least(_history_clock(incidents[0]["trigger_clock"]), clock)))
        return
    prior_epoch = anchor["initial_epoch"]
    for index, incident in enumerate(incidents):
        end = _history_clock(incident["trigger_clock"])
        if epoch == prior_epoch and _watch_time_at_least(clock, start) and _watch_time_at_least(end, clock):
            if index == 0 and not anchor["initial_locked"] or reason in {"identity-mismatch", "consent-denied"}:
                return
        prior_epoch, start = incident["security_epoch"], end
    _require(epoch == prior_epoch and _watch_time_at_least(clock, start)
             and (not incidents and not anchor["initial_locked"] or reason in {"identity-mismatch", "consent-denied"}))


def _validate_security_history(rows, clock, security):
    _require(len(rows["security_history"]) == 1)
    anchor = rows["security_history"][0]
    initial = _history_clock(anchor["initial_clock"])
    _require(anchor["singleton"] == 1 and initial["trusted"] and _watch_time_at_least(clock, initial))
    _integer(anchor["initial_epoch"])
    _require(type(anchor["initial_locked"]) is int and anchor["initial_locked"] in (0, 1))
    fixtures = {}
    for f in rows["security_incident_fixtures"]:
        incident = _decode_watch(f["document"], OfflineSecurityIncident, _incident)
        _require(f["incident_id"] == incident.incident_id and f["digest"] == _digest(f["document"]))
        fixtures[incident.incident_id] = (incident, f)
    ordered = sorted(rows["security_incidents"], key=lambda r: r["ordinal"])
    stops = {r["run_id"]: r for r in rows["watch_stops"]}
    watches = {r["run_id"]: r for r in rows["watch_runs"]}
    run_ops = {r["run_id"]: r["operation_id"] for r in rows["watch_run_fixtures"]}
    audit = {r["event_id"]: r for r in rows["security_audit"]}
    outbox = {r["outbox_id"]: r for r in rows["security_outbox"]}
    by_id = {r["incident_id"]: r for r in ordered}
    epoch, prev, last = anchor["initial_epoch"], None, initial
    manifest = _security_manifest(rows)
    if anchor["initial_locked"]:
        _require(not any(manifest["counts"].values()))
    for ordinal, row in enumerate(ordered, 1):
        iid = row["incident_id"]
        _require(iid in fixtures)
        incident, f = fixtures[iid]
        _require(row["ordinal"] == ordinal and row["prev_incident_id"] == prev and row["previous_epoch"] == epoch == incident.expected_epoch
                 and row["security_epoch"] == min(epoch + 1, MAX_INT) and (row["document"], row["digest"]) == (f["document"], f["digest"]))
        trigger = _history_clock(row["trigger_clock"])
        _require(_watch_time_at_least(trigger, last) and _watch_time_at_least(clock, trigger))
        _require(last["trusted"] or not trigger["trusted"])
        if not trigger["trusted"]:
            _require(not clock["trusted"] and _watch_time_at_least(trigger, clock))
        if ordinal == 1:
            _require(row["manifest_document"] == _json(manifest) and row["manifest_digest"] == _digest(row["manifest_document"]))
        else:
            _require(row["manifest_document"] is None and row["manifest_digest"] is None)
        inventory = []
        for rid, watch in watches.items():
            stop = stops.get(rid)
            _require(stop is not None and watch["fenced"] == 1)
            registered = _history_clock(watch["registered_clock"])
            linked = stop["security_incident_id"]
            if linked is not None:
                _require(linked in by_id)
                link = by_id[linked]
                if stop["at_registration"]:
                    included = ordinal > link["ordinal"]
                    _require(_watch_time_at_least(registered, _history_clock(link["trigger_clock"])))
                else:
                    _require(link["ordinal"] == 1)
                    included = True
            else:
                included = True
            if included:
                _require(_watch_time_at_least(trigger, registered))
                inventory.append(rid)
            else:
                _require(_watch_time_at_least(registered, trigger))
        inventory.sort()
        stop_ids = [stops[r]["stop_id"] for r in inventory]
        operations = {run_ops[r] for r in inventory}
        untracked = sorted(r["claim_id"] for r in rows["claims"] if r["operation_id"] not in operations)
        event = _incident_event(row, inventory, stop_ids, untracked)
        result = _incident_result(iid, "locked", previous_epoch=epoch, security_epoch=row["security_epoch"], locked=True,
                                  stop_ids=stop_ids, untracked_claim_ids=untracked, audit_id=row["audit_id"], outbox_id=row["outbox_id"])
        _id(row["audit_id"])
        _id(row["outbox_id"])
        _require(row["event"] == _json(event) and row["response"] == _json(result))
        a, o = audit.pop(row["audit_id"], None), outbox.pop(row["outbox_id"], None)
        _require(a is not None and o is not None and a["incident_id"] == o["incident_id"] == iid
                 and a["event"] == o["event"] == row["event"] and o["delivery_status"] == "pending")
        epoch, prev, last = row["security_epoch"], iid, trigger
    _require(not audit and not outbox and anchor["head_seq"] == len(ordered) and anchor["head_incident_id"] == prev
             and security["epoch"] == epoch and security["locked"] == int(bool(ordered) or bool(anchor["initial_locked"])))


def _security_reserve(con):
    if not con.execute("SELECT 1 FROM security_incident_fixtures LIMIT 1").fetchone() or not con.execute("SELECT 1 FROM security WHERE locked=0").fetchone():
        return
    p = con.execute("PRAGMA page_size").fetchone()[0]
    _require(type(p) is int and 512 <= p <= 65536 and p & (p - 1) == 0)
    l = max(4096, p)
    def round_p(n):
        return ((n + p - 1) // p) * p
    u = con.execute("SELECT count(*) FROM watch_runs WHERE fenced=0").fetchone()[0]
    r = con.execute("SELECT count(*) FROM watch_runs").fetchone()[0]
    c = con.execute("SELECT count(*) FROM claims").fetchone()[0]
    headroom = 32 * l + u * (16 * l + 3 * round_p(8192)) + round_p(70 * (7 * r + 4 * c) + 16384)
    _require(con.execute("PRAGMA page_count").fetchone()[0] * p + headroom <= MAX_STATE)


def _rows(con, table, order):
    return [dict(row) for row in con.execute(f"SELECT * FROM {table} ORDER BY {order}")]


def _event(intent, admission_id, clock, event_id):
    return {**asdict(intent), "event_type": "dispatch.prepared", "notification_required": True,
            "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"], "boot_id": clock["boot_id"],
            "admission_id": admission_id, "event_id": event_id}


def _claim_event(i, aid, claim):
    return {**_event(i, aid, claim, claim["audit_id"]), "event_type": "dispatch.claimed",
            "claim_id": claim["claim_id"], "outcome": "unknown"}


def _result_event(i, aid, claim, receipt, audit_id):
    clock = {"utc_ns": receipt.observed_utc_ns, "boottime_ns": receipt.observed_boottime_ns,
             "boot_id": receipt.boot_id}
    return {**_event(i, aid, clock, audit_id), "event_type": "dispatch.result", "claim_id": claim["claim_id"],
            "receipt_event_id": receipt.event_id, "source_event_id": receipt.source_event_id,
            "source": receipt.source, "sequence": receipt.sequence, "external_ref": receipt.external_ref,
            "outcome": receipt.outcome, "evidence_digest": receipt.evidence_digest,
            "observed_utc_ns": receipt.observed_utc_ns, "observed_boottime_ns": receipt.observed_boottime_ns}


def _settlement_outcome(s, i, receipt):
    _require(s.operation_id == i.operation_id and s.receipt_event_id == receipt.event_id
             and receipt.outcome != "unknown")
    _receipt_identity(receipt, i)
    bounds = {b.window_id: b.amount for b in i.bounds}
    _require(set(bounds) == {b.window_id for b in s.usage})
    if receipt.outcome == "confirmed-not-started":
        _require(all(b.amount == 0 for b in s.usage))
    return "overrun" if any(b.amount > bounds[b.window_id] for b in s.usage) else "settled"


def _settlement_event(i, aid, claim, receipt, s, outcome, row):
    return {**_result_event(i, aid, claim, receipt, row["audit_id"]),
            "event_type": "dispatch." + outcome, "outcome": outcome,
            "settlement_id": s.settlement_id, "receipt_outcome": receipt.outcome,
            "receipt_evidence_digest": receipt.evidence_digest, "evidence_digest": s.evidence_digest,
            "usage": asdict(s)["usage"], "settlement_ordinal": row["ordinal"]}


def _settlement_response(row, status):
    return {"status": status, "operation_id": row["operation_id"], "settlement_id": row["settlement_id"],
            "receipt_event_id": row["receipt_event_id"], "audit_id": row["audit_id"],
            "outbox_id": row["outbox_id"], "outcome": row["outcome"], "dispatch_allowed": False}


def _accounting(windows, reservations, settlements):
    """Project exact Python integers; SQLite stores only original bounded amounts."""
    values = {}
    for w in windows:
        values[w["window_id"]] = {"spent": w["spent"], "worker_spent": w["worker_spent"],
                                  "reserved_total": 0, "reserved_worker": 0, "observed_overrun_total": 0,
                                  "observed_overrun_worker": 0, "has_reservation": False, "has_worker": False}
    settled = {r["operation_id"]: (r["outcome"], {b.window_id: b.amount for b in _decode_settlement(r["document"]).usage})
               for r in settlements}
    for r in reservations:
        totals = values[r["window_id"]]
        worker = r["is_worker"]
        outcome, amounts = settled.get(r["operation_id"], (None, {}))
        totals["has_reservation"] = True
        totals["has_worker"] |= bool(worker)
        if outcome == "settled":
            actual = amounts[r["window_id"]]
            totals["spent"] += actual
            totals["worker_spent"] += actual * worker
        else:
            totals["reserved_total"] += r["amount"]
            totals["reserved_worker"] += r["amount"] * worker
            if outcome == "overrun":
                actual = amounts[r["window_id"]]
                totals["observed_overrun_total"] += actual
                totals["observed_overrun_worker"] += actual * worker
    for totals in values.values():
        totals["observed_spent_total"] = totals["spent"] + totals["observed_overrun_total"]
        totals["observed_spent_worker"] = totals["worker_spent"] + totals["observed_overrun_worker"]
    return values


def _receipt_identity(r, i):
    fields = ("operation_id", "project_id", "task_id", "attempt_id", "run_id", "lease_generation",
              "security_epoch", "consent_revision", "policy_revision")
    _require(all(getattr(r, name) == getattr(i, name) for name in fields))


def _receipt_step(r, i, claim, clock, prior):
    _receipt_identity(r, i)
    _require(r.boot_id == claim["boot_id"] == clock["boot_id"])
    low_utc = prior.observed_utc_ns if prior else claim["utc_ns"]
    low_boot = prior.observed_boottime_ns if prior else claim["boottime_ns"]
    _require(low_utc <= r.observed_utc_ns <= clock["utc_ns"] and
             low_boot <= r.observed_boottime_ns <= clock["boottime_ns"])
    _require(r.sequence == (prior.sequence + 1 if prior else 1))
    _require(prior is None or (prior.source == r.source and prior.outcome == "unknown"))
    if prior and prior.external_ref is not None:
        _require(r.external_ref == prior.external_ref)
    if r.outcome in {"confirmed-succeeded", "confirmed-failed"}:
        _require(r.external_ref is not None)
    elif r.outcome == "confirmed-not-started":
        _require(r.external_ref is None and (prior is None or prior.external_ref is None))


def _event_pairs(rows):
    """Index event pairs by audit ID, and reject orphaned copies."""
    pairs = {}
    by_id = {r["event_id"]: r for r in rows["audit"]}
    for outbox in rows["outbox"]:
        _id(outbox["outbox_id"])
        event = json.loads(outbox["event"])
        _require(type(event) is dict)
        eid = event.get("event_id")
        _id(eid)
        audit = by_id.pop(eid, None)
        _require(audit is not None and audit["operation_id"] == outbox["operation_id"]
                 and audit["event"] == outbox["event"])
        pairs[eid] = (audit, outbox, event)
    _require(not by_id)
    return pairs


def _take_event(pairs, audit_id, outbox_id, op, expected):
    pair = pairs.pop(audit_id, None)
    _require(pair is not None)
    audit, outbox, _ = pair
    _require(outbox["outbox_id"] == outbox_id and audit["operation_id"] == op and audit["event"] == _json(expected))


def _event_capacity(con):
    for table in ("audit", "outbox"):
        _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)


@contextmanager
def _mutation(con, *, growth=False):
    """After policy checks only, classify durable-write failures and roll back."""
    try:
        yield
        if growth:
            _security_reserve(con)
        _validate_state(con)
    except Exception:
        raise LedgerStorageError("offline ledger storage failed") from None


def _append_event(con, op, audit_id, outbox_id, event):
    doc = _json(event)
    _require(con.execute("INSERT INTO audit VALUES (?,?,?)", (audit_id, op, doc)).rowcount == 1)
    _require(con.execute("INSERT INTO outbox (outbox_id,operation_id,event) VALUES (?,?,?)", (outbox_id, op, doc)).rowcount == 1)


def _claim_response(row, status):
    return {"status": status, "operation_id": row["operation_id"], "claim_id": row["claim_id"],
            "audit_id": row["audit_id"], "outbox_id": row["outbox_id"], "dispatch_allowed": False}


def _result_response(row, receipt, status):
    return {"status": status, "operation_id": receipt.operation_id, "event_id": receipt.event_id,
            "audit_id": row["audit_id"], "outbox_id": row["outbox_id"], "outcome": receipt.outcome,
            "dispatch_allowed": False}


def _validate_consent(rows, clock):
    fixtures = {}
    total_bounds = 0
    for table, key, cls, validate in CONSENT_FIXTURES:
        values = {}
        for row in rows[table]:
            data = _decode_consent(row["document"], cls, validate)
            _require(getattr(data, key) == row[key] and _digest(row["document"]) == row["digest"])
            if cls in (OfflineConsentDecision, OfflineCapability):
                total_bounds += len(data.intent.bounds)
                _require(total_bounds <= MAX_ROWS)
            values[row[key]] = (data, row)
        fixtures[table] = values
    audits = {r["event_id"]: r for r in rows["consent_audit"]}
    outboxes = {r["outbox_id"]: r for r in rows["consent_outbox"]}
    history = {r["decision_id"]: r for r in rows["revocations"]}
    for decision_id, (decision, state) in fixtures["decisions"].items():
        _integer(state["current_generation"])
        _require(type(state["revoked"]) is int and state["revoked"] in (0, 1))
        row = history.pop(decision_id, None)
        if row is None:
            _require(state["current_generation"] == decision.generation and state["revoked"] == 0
                     and state["revocation_id"] is None)
            continue
        source = fixtures["revocation_fixtures"].get(row["command_id"])
        _require(source is not None)
        command, fixture = source
        _require((row["document"], row["digest"]) == (fixture["document"], fixture["digest"]))
        _require(command.decision_id == decision_id and command.grantor_id == decision.grantor_id
                 and command.expected_generation == decision.generation)
        generation = min(decision.generation + 1, MAX_INT)
        _require(row["generation"] == generation == state["current_generation"] and state["revoked"] == 1
                 and state["revocation_id"] == command.command_id)
        sample = ClockSample(row["boot_id"], row["utc_ns"], row["boottime_ns"])
        _clock(sample)
        _require(type(row["trusted"]) is int and row["trusted"] in (0, 1)
                 and sample.boot_id == clock["boot_id"] and sample.utc_ns <= clock["utc_ns"]
                 and sample.boottime_ns <= clock["boottime_ns"])
        if not row["trusted"]:
            _require(not clock["trusted"] and sample.utc_ns == clock["utc_ns"] and sample.boottime_ns == clock["boottime_ns"])
        _id(row["audit_id"])
        _id(row["outbox_id"])
        audit = audits.pop(row["audit_id"], None)
        outbox = outboxes.pop(row["outbox_id"], None)
        event = _json(_revocation_event(command, decision, row))
        _require(audit is not None and outbox is not None and audit["decision_id"] == outbox["decision_id"] == decision_id
                 and audit["event"] == outbox["event"] == event)
    _require(not any((history, audits, outboxes)))


def _validate_broker_windows(request, evidence, rows, policy, clock, *, includes_own_hold=False):
    i = request.quota_request.intent
    windows = {r["window_id"]: r for r in rows["windows"] if r["pool_id"] == i.pool_id}
    observations = [_decode_quota(r["document"], OfflineQuotaObservation, _quota_observation) for r in rows["quota_observations"]]
    observations = [o for o in observations if o.pool_id == i.pool_id]
    by_window = {o.window_id: o for o in observations}
    active = {key for key, w in windows.items() if w["start_utc_ns"] <= clock["utc_ns"] < w["end_utc_ns"]}
    active_obs = [o for o in observations if o.start_utc_ns <= clock["utc_ns"] < o.end_utc_ns]
    bounds = {b.window_id: b.amount for b in i.bounds}
    _require(_quota_periods_consistent(observations) and active == set(bounds)
             and {o.window_id for o in active_obs} == active and len(active_obs) == len(policy.required_limits)
             and {o.limit_id for o in active_obs} == set(policy.required_limits)
             and {"daily", "weekly"} <= {o.kind for o in active_obs})
    _require(type(evidence) is list and len(evidence) == len(bounds))
    warnings = []
    for record, window_id in zip(evidence, sorted(bounds)):
        keys = {"window_id", "observation_id", "observation_digest", "start_utc_ns", "end_utc_ns",
                "cap", "manager_reserve", "spent", "worker_spent", "reserved_total", "reserved_worker", "bound", "warning"}
        if includes_own_hold:
            keys.add("own_held_amount")
        _require(type(record) is dict and set(record) == keys)
        obs, w = by_window[window_id], windows[window_id]
        _require(_quota_window_matches(obs, w, policy) and _quota_freshness(obs, clock) == "fresh"
                 and w["manager_reserve"] == (w["cap"] + 3) // 4)
        if obs.kind == "daily":
            _require(_quota_daily_matches(obs, by_window, windows, policy, clock))
        for key in ("start_utc_ns", "end_utc_ns", "cap", "manager_reserve", "spent", "worker_spent", "reserved_total", "reserved_worker", "bound"):
            _integer(record[key])
        _boolean(record["warning"])
        _require((record["window_id"], record["observation_id"], record["observation_digest"], record["bound"])
                 == (window_id, obs.observation_id, _digest(_json(asdict(obs))), bounds[window_id]))
        _require(all(record[k] == w[k] for k in ("start_utc_ns", "end_utc_ns", "cap", "manager_reserve")))
        _require(record["spent"] >= w["spent"] and record["worker_spent"] >= w["worker_spent"]
                 and record["worker_spent"] <= record["spent"] and record["reserved_worker"] <= record["reserved_total"])
        worker_cap = w["cap"] - w["manager_reserve"]
        worker = i.role not in MANAGERS
        if includes_own_hold:
            _integer(record["own_held_amount"])
            _require(record["own_held_amount"] == record["bound"] and record["reserved_total"] >= record["own_held_amount"]
                     and (not worker or record["reserved_worker"] >= record["own_held_amount"]))
        addition = 0 if includes_own_hold else record["bound"]
        total = record["spent"] + record["reserved_total"] + addition
        worker_total = record["worker_spent"] + record["reserved_worker"] + addition
        _require(total <= w["cap"] and (not worker or worker_total <= worker_cap))
        warning = (w["cap"] > 0 and 5 * total >= 4 * w["cap"]) or (worker and worker_cap > 0 and 5 * worker_total >= 4 * worker_cap)
        _require(record["warning"] == warning)
        if warning:
            warnings.append(window_id)
    return warnings


def _validate_broker(rows, clock, security):
    fixtures = {}
    total_bounds = 0
    for f in rows["broker_requests"]:
        req = _decode_broker(f["document"])
        total_bounds += sum(len(i.bounds) for i in _broker_intents(req))
        _require(total_bounds <= MAX_ROWS and f["broker_request_id"] == req.broker_request_id
                 and f["admission_id"] == _broker_admission(f["document"]) and f["digest"] == _digest(f["document"]))
        fixtures[req.broker_request_id] = (req, f)
    scope = _broker_scope(req for req, _ in fixtures.values())
    if not fixtures:
        _require(not any(rows[t] for t in ("broker_decisions", "broker_audit", "broker_outbox", "broker_capability_uses",
                                           "broker_claim_decisions", "broker_claim_audit", "broker_claim_outbox")))
        _require(all(r["broker_request_id"] is None for r in rows["operations"]))
        return
    operations = {r["operation_id"]: r for r in rows["operations"]}
    admissions = {r["admission_id"]: r for r in rows["admissions"]}
    uses = {r["broker_request_id"]: r for r in rows["broker_capability_uses"]}
    audits = {r["event_id"]: r for r in rows["broker_audit"]}
    outboxes = {r["outbox_id"]: r for r in rows["broker_outbox"]}
    principals = {r["principal_id"]: r for r in rows["principals"]}
    decisions = {r["decision_id"]: r for r in rows["decisions"]}
    capabilities = {r["capability_id"]: r for r in rows["capabilities"]}
    quota_requests = {r["request_id"]: r for r in rows["quota_requests"]}
    policies = {r["policy_id"]: r for r in rows["quota_policies"]}
    linked_admissions, linked_ops = set(), set()
    for row in rows["broker_decisions"]:
        rid = row["broker_request_id"]
        _require(rid in fixtures)
        req, f = fixtures[rid]
        c, q = req.consent_request, req.quota_request
        i = c.intent
        _require(row["request_digest"] == f["digest"])
        result, e = json.loads(row["response"]), json.loads(row["evidence"])
        _require(type(result) is dict and type(e) is dict and _json(result) == row["response"] and _json(e) == row["evidence"])
        baseline = _broker_result(req)
        _require(set(result) == set(baseline) and result["status"] == result["outcome"] and result["status"] in {"prepared", "denied"})
        _require(set(e) == {"clock", "security_epoch", "current_generation", "principal_digest", "decision_digest", "capability_digest",
                            "quota_request_digest", "policy_digest", "windows"})
        historical = e["clock"]
        _require(type(historical) is dict and set(historical) == {"boot_id", "utc_ns", "boottime_ns", "trusted"})
        _clock(ClockSample(historical["boot_id"], historical["utc_ns"], historical["boottime_ns"]))
        _boolean(historical["trusted"])
        _integer(e["security_epoch"])
        _require(historical["boot_id"] == clock["boot_id"]
                 and historical["utc_ns"] <= clock["utc_ns"] and historical["boottime_ns"] <= clock["boottime_ns"])
        if not historical["trusted"]:
            _require(not clock["trusted"] and historical["utc_ns"] == clock["utc_ns"] and historical["boottime_ns"] == clock["boottime_ns"])
        reason = result["reason"]
        _historical_epoch(rows, e["security_epoch"], historical, result["outcome"] == "prepared", reason)
        identity = _broker_identity(req)
        _require((reason == "identity-mismatch") == (not identity))
        p_row, cap_row, d_row, qr_row, pol_row = (None,) * 5
        principal = cap = decision = policy = None
        if identity:
            p_row, cap_row = principals.get(c.principal_id), capabilities.get(c.capability_id)
            if p_row and cap_row:
                principal = _decode_consent(p_row["document"], OfflinePrincipal, _principal)
                cap = _decode_consent(cap_row["document"], OfflineCapability, _capability)
                d_row = decisions.get(cap.decision_id)
                if d_row:
                    decision = _decode_consent(d_row["document"], OfflineConsentDecision, _decision)
            if reason != "consent-denied":
                qr_row = quota_requests.get(q.request_id)
                if qr_row and qr_row["document"] == _json(asdict(q)):
                    pol_row = policies.get(q.policy_id)
                    if pol_row:
                        policy = _decode_quota(pol_row["document"], OfflineQuotaPolicy, _quota_policy)
        for key, linked in (("principal_digest", p_row), ("capability_digest", cap_row), ("decision_digest", d_row),
                            ("quota_request_digest", qr_row), ("policy_digest", pol_row)):
            _require(e[key] == (linked["digest"] if linked else None))
        if d_row:
            _integer(e["current_generation"])
            _require(e["current_generation"] in {decision.generation, d_row["current_generation"]})
        else:
            _require(e["current_generation"] is None)
        _id(row["broker_audit_id"])
        _id(row["broker_outbox_id"])
        baseline.update(broker_audit_id=row["broker_audit_id"], broker_outbox_id=row["broker_outbox_id"], reason=reason)
        if result["outcome"] == "prepared":
            _require(reason is None and identity and all((principal, cap, decision, policy)) and historical["trusted"])
            _require(principal.role != "assistant" and all(getattr(principal, key) == getattr(i, key) for key in ("project_id", "task_id", "attempt_id", "run_id", "worker_id", "actor_id", "role"))
                     and principal.provider_id == c.provider_id and principal.model_id == c.model_id
                     and principal.principal_id == c.principal_id == cap.principal_id == decision.principal_id
                     and decision.intent == cap.intent == i and decision.effect == cap.effect == c.effect
                     and decision.decision == "Allowed" and set(decision.allowed_layers) == CONSENT_LAYERS and cap.single_use and not cap.delegable
                     and e["current_generation"] == decision.generation == cap.generation == i.lease_generation < MAX_INT
                     and e["security_epoch"] == decision.security_epoch == cap.security_epoch == i.security_epoch
                     and historical["boot_id"] == decision.boot_id == cap.boot_id
                     and historical["utc_ns"] < cap.expires_utc_ns <= decision.expires_utc_ns
                     and historical["boottime_ns"] < cap.expires_boottime_ns <= decision.expires_boottime_ns)
            _require(not q.requires_extra_paid_api and (policy.pool_id, policy.provider_id, policy.model_id, policy.policy_revision)
                     == (i.pool_id, q.provider_id, q.model_id, i.policy_revision))
            warnings = _validate_broker_windows(req, e["windows"], rows, policy, historical)
            op_id, aid = i.operation_id, f["admission_id"]
            _require(row["prepared_operation_id"] == op_id and row["admission_id"] == aid)
            op, admission = operations.get(op_id), admissions.get(aid)
            _require(op is not None and admission is not None and op["broker_request_id"] == rid and op["status"] in {"prepared", "claimed"}
                     and op["admission_id"] == aid and op["intent"] == admission["intent"] == _document(i)
                     and admission["used"] == 1 and admission["revoked"] == 0 and admission["current_generation"] == i.lease_generation
                     and admission["boot_id"] == cap.boot_id and admission["expires_utc_ns"] == min(cap.expires_utc_ns, decision.expires_utc_ns)
                     and admission["expires_boottime_ns"] == min(cap.expires_boottime_ns, decision.expires_boottime_ns))
            use = uses.pop(rid, None)
            _require(use is not None and tuple(use.values()) == (c.capability_id, rid, op_id))
            reservations = sorted(r["reservation_id"] for r in rows["reservations"] if r["operation_id"] == op_id)
            original_audit = [r for r in rows["audit"] if r["operation_id"] == op_id and json.loads(r["event"]).get("event_type") == "dispatch.prepared"]
            original_outbox = [r for r in rows["outbox"] if r["operation_id"] == op_id and json.loads(r["event"]).get("event_type") == "dispatch.prepared"]
            _require(len(original_audit) == len(original_outbox) == 1)
            audit_id = original_audit[0]["event_id"]
            _require(original_audit[0]["event"] == _json(_event(i, aid, historical, audit_id)))
            baseline.update(status="prepared", outcome="prepared", admission_id=aid, audit_id=audit_id,
                            reservation_ids=reservations, outbox_ids=[original_outbox[0]["outbox_id"]], warning_window_ids=warnings)
            linked_admissions.add(aid)
            linked_ops.add(op_id)
        else:
            _require(reason in {"identity-mismatch", "consent-denied", "quota-denied"} and row["prepared_operation_id"] is None
                     and row["admission_id"] is None and e["windows"] == [] and rid not in uses)
        _require(_json(result) == _json(baseline))
        audit, outbox = audits.pop(row["broker_audit_id"], None), outboxes.pop(row["broker_outbox_id"], None)
        event = _json(_broker_event(result, e))
        _require(audit is not None and outbox is not None and audit["broker_request_id"] == outbox["broker_request_id"] == rid
                 and audit["event"] == outbox["event"] == event and outbox["delivery_status"] == "pending")
    _require(not any((uses, audits, outboxes)))
    for aid, admission in admissions.items():
        _require(_broker_overlap(scope, _decode_intent(admission["intent"]), aid) == (aid in linked_admissions))
    for op_id, op in operations.items():
        _require((op["broker_request_id"] is not None) == (op_id in linked_ops))
        _require(_broker_overlap(scope, _decode_intent(op["intent"]), op["admission_id"]) == (op_id in linked_ops))
    _validate_broker_claims(rows, clock, security, fixtures, operations)


def _validate_broker_claims(rows, clock, security, fixtures, operations):
    prepared = {r["broker_request_id"]: r for r in rows["broker_decisions"]}
    audit = {r["event_id"]: r for r in rows["broker_claim_audit"]}
    outbox = {r["outbox_id"]: r for r in rows["broker_claim_outbox"]}
    claims_by_id = {r["claim_id"]: r for r in rows["claims"]}
    claims_by_op = {r["operation_id"]: r for r in rows["claims"]}
    policies = {r["policy_id"]: r for r in rows["quota_policies"]}
    caps = {r["capability_id"]: r for r in rows["capabilities"]}
    decisions = {r["decision_id"]: r for r in rows["decisions"]}
    admissions = {r["admission_id"]: r for r in rows["admissions"]}
    successful = set()
    for row in rows["broker_claim_decisions"]:
        rid, claim_id = row["broker_request_id"], row["claim_id"]
        _id(claim_id)
        _require(rid in fixtures and rid in prepared)
        request, fixture = fixtures[rid]
        c1 = prepared[rid]
        c1_result, c1_evidence = json.loads(c1["response"]), json.loads(c1["evidence"])
        _require(c1_result["outcome"] == "prepared" and row["request_digest"] == fixture["digest"] == c1["request_digest"])
        i = request.consent_request.intent
        _require(row["operation_id"] == i.operation_id == c1["prepared_operation_id"])
        op = operations.get(i.operation_id)
        _require(op is not None and op["broker_request_id"] == rid)
        result, e = json.loads(row["response"]), json.loads(row["evidence"])
        baseline = _broker_claim_result(request, claim_id)
        _require(type(result) is dict and type(e) is dict and _json(result) == row["response"] and _json(e) == row["evidence"]
                 and set(result) == set(baseline) and result["status"] == result["outcome"] and result["status"] in {"claimed", "denied"})
        _require(set(e) == set(c1_evidence) | {"own_reservation_ids", "includes_own_hold"})
        _require(e["includes_own_hold"] is True and e["own_reservation_ids"] == c1_result["reservation_ids"])
        historical, origin = e["clock"], c1_evidence["clock"]
        _require(type(historical) is dict and set(historical) == {"boot_id", "utc_ns", "boottime_ns", "trusted"})
        _clock(ClockSample(historical["boot_id"], historical["utc_ns"], historical["boottime_ns"]))
        _boolean(historical["trusted"])
        _integer(e["security_epoch"])
        _require(historical["boot_id"] == origin["boot_id"] == clock["boot_id"]
                 and origin["utc_ns"] <= historical["utc_ns"] <= clock["utc_ns"]
                 and origin["boottime_ns"] <= historical["boottime_ns"] <= clock["boottime_ns"])
        if not historical["trusted"]:
            _require(not clock["trusted"] and historical["utc_ns"] == clock["utc_ns"] and historical["boottime_ns"] == clock["boottime_ns"])
        reason = result["reason"]
        _historical_epoch(rows, e["security_epoch"], historical, result["outcome"] == "claimed", reason)
        if result["outcome"] == "claimed":
            _require(e["security_epoch"] == c1_evidence["security_epoch"])
        _require(_broker_identity(request) and reason != "identity-mismatch")
        for key in ("principal_digest", "decision_digest", "capability_digest"):
            _require(e[key] == c1_evidence[key])
        for key in ("quota_request_digest", "policy_digest"):
            _require(e[key] == (None if reason == "consent-denied" else c1_evidence[key]))
        cap = _decode_consent(caps[request.consent_request.capability_id]["document"], OfflineCapability, _capability)
        decision = decisions[cap.decision_id]
        _integer(e["current_generation"])
        _require(e["current_generation"] in {c1_evidence["current_generation"], decision["current_generation"]})
        _id(row["broker_audit_id"])
        _id(row["broker_outbox_id"])
        baseline.update(broker_audit_id=row["broker_audit_id"], broker_outbox_id=row["broker_outbox_id"], reason=reason)
        claim = claims_by_op.get(i.operation_id)
        if result["outcome"] == "claimed":
            _require(reason is None and historical["trusted"] and e["current_generation"] == c1_evidence["current_generation"] == i.lease_generation < MAX_INT
                     and op["status"] == "claimed" and claim is not None and claim["claim_id"] == row["wp1_claim_id"] == claim_id)
            a = admissions[op["admission_id"]]
            _require(historical["utc_ns"] < a["expires_utc_ns"] and historical["boottime_ns"] < a["expires_boottime_ns"]
                     and (claim["boot_id"], claim["utc_ns"], claim["boottime_ns"]) == (historical["boot_id"], historical["utc_ns"], historical["boottime_ns"]))
            policy = _decode_quota(policies[request.quota_request.policy_id]["document"], OfflineQuotaPolicy, _quota_policy)
            warnings = _validate_broker_windows(request, e["windows"], rows, policy, historical, includes_own_hold=True)
            static_fields = ("window_id", "observation_id", "observation_digest", "start_utc_ns", "end_utc_ns", "cap", "manager_reserve", "bound")
            _require([tuple(w[k] for k in static_fields) for w in e["windows"]] ==
                     [tuple(w[k] for k in static_fields) for w in c1_evidence["windows"]])
            # WP1 validates the entire original event chain independently.
            # This validates the exact C2 claim ID and original claim evidence.
            baseline.update(status="claimed", outcome="claimed", audit_id=claim["audit_id"], outbox_id=claim["outbox_id"], warning_window_ids=warnings)
            successful.add(i.operation_id)
        else:
            _require(reason in {"consent-denied", "quota-denied"} and claim is None and row["wp1_claim_id"] is None
                     and op["status"] == "prepared" and claim_id not in claims_by_id and e["windows"] == [])
        _require(_json(result) == _json(baseline))
        a, o = audit.pop(row["broker_audit_id"], None), outbox.pop(row["broker_outbox_id"], None)
        event = _json(_broker_claim_event(result, e))
        _require(a is not None and o is not None and a["broker_request_id"] == o["broker_request_id"] == rid
                 and a["event"] == o["event"] == event and o["delivery_status"] == "pending")
    _require(not audit and not outbox)
    _require(successful == {op_id for op_id, op in operations.items() if op["broker_request_id"] is not None and op["status"] == "claimed"})
    _require(successful == {op_id for op_id in claims_by_op if operations[op_id]["broker_request_id"] is not None})


def _worker_link(binding, spec, rows):
    """Resolve only immutable synthetic C2 relations, not current authority."""
    def find(table, key, value):
        return next((r for r in rows[table] if r[key] == value), None)

    f = find("broker_requests", "broker_request_id", binding.broker_request_id)
    p = find("broker_decisions", "broker_request_id", binding.broker_request_id)
    c = find("broker_claim_decisions", "broker_request_id", binding.broker_request_id)
    op = find("operations", "operation_id", binding.operation_id)
    claim = find("claims", "claim_id", binding.claim_id)
    use = find("broker_capability_uses", "broker_request_id", binding.broker_request_id)
    if not all((f, p, c, op, claim, use)):
        return None
    request = _decode_broker(f["document"])
    i = request.consent_request.intent
    prepare, claimed = json.loads(p["response"]), json.loads(c["response"])
    if (prepare["outcome"] != "prepared" or claimed["outcome"] != "claimed"
            or not (i.operation_id == binding.operation_id == p["prepared_operation_id"] == c["operation_id"] == claim["operation_id"])
            or binding.claim_id != c["claim_id"] or c["wp1_claim_id"] != binding.claim_id
            or op["broker_request_id"] != binding.broker_request_id or op["status"] != "claimed"
            or op["intent"] != _document(i) or op["admission_id"] != prepare["admission_id"]
            or use["operation_id"] != i.operation_id or use["capability_id"] != request.consent_request.capability_id
            or spec.candidate_commit != i.candidate_commit or not _worker_allow(request.consent_request.effect)):
        return None
    admission = find("admissions", "admission_id", op["admission_id"])
    if admission is None or admission["used"] != 1 or admission["intent"] != op["intent"]:
        return None
    reservations = [r for r in rows["reservations"] if r["operation_id"] == i.operation_id]
    own_hold = {r["window_id"]: r["amount"] for r in reservations}
    if (sorted(r["reservation_id"] for r in reservations) != prepare["reservation_ids"]
            or own_hold != {b.window_id: b.amount for b in i.bounds}
            or any(r["is_worker"] != int(i.role not in MANAGERS) for r in reservations)):
        return None
    return {"request": request, "claim_evidence": json.loads(c["evidence"]), "admission": admission,
            "operation": op, "own_hold": own_hold}


WORKER_LINK_TABLES = ("broker_requests", "broker_decisions", "broker_claim_decisions", "operations", "claims",
                      "broker_capability_uses", "admissions", "reservations", "inbox", "settlements")


def _worker_link_from_db(con, binding, spec):
    rows = {t: [dict(r) for r in con.execute(f"SELECT * FROM {t}")] for t in WORKER_LINK_TABLES}
    link = _worker_link(binding, spec, rows)
    if link is not None and (any(r["operation_id"] == binding.operation_id for r in rows["inbox"])
                             or any(r["operation_id"] == binding.operation_id for r in rows["settlements"])):
        return None
    return link


def _worker_historical_time(link, historical, rows):
    origin = link["claim_evidence"]["clock"]
    a = link["admission"]
    _require(historical["boot_id"] == origin["boot_id"] == a["boot_id"]
             and origin["utc_ns"] <= historical["utc_ns"] < a["expires_utc_ns"]
             and origin["boottime_ns"] <= historical["boottime_ns"] < a["expires_boottime_ns"])
    observed = {r["observation_id"]: r for r in rows["quota_observations"]}
    for w in link["claim_evidence"]["windows"]:
        _require(w["start_utc_ns"] <= historical["utc_ns"] < w["end_utc_ns"] and w["observation_id"] in observed)
        row = observed[w["observation_id"]]
        o = _decode_quota(row["document"], OfflineQuotaObservation, _quota_observation)
        _require(_quota_freshness(o, {**historical, "trusted": True}) == "fresh")


def _worker_elapsed(spec, session, clock):
    utc = clock["utc_ns"] - session["utc_ns"]
    boot = clock["boottime_ns"] - session["boottime_ns"]
    return clock["boot_id"] == session["boot_id"] and all(0 <= elapsed < min(spec.wall_ns, spec.idle_ns) for elapsed in (utc, boot))


def _validate_workers(rows, clock):
    specs, bindings, fixtures = {}, {}, {}
    for row in rows["worker_specs"]:
        s = _decode_worker(row["document"], OfflineWorkerSpec, _worker_spec)
        _require(s.spec_id == row["spec_id"] and _digest(row["document"]) == row["digest"])
        specs[s.spec_id] = (s, row)
    for row in rows["worker_bindings"]:
        b = _decode_worker(row["document"], OfflineWorkerBinding, _worker_binding)
        _require((row["binding_id"], row["operation_id"], row["ownership_token"]) == (b.binding_id, b.operation_id, b.ownership_token)
                 and _digest(row["document"]) == row["digest"])
        bindings[b.binding_id] = (b, row)
    total = 0
    for row in rows["broker_frame_fixtures"]:
        f = _decode_worker(row["document"], OfflineBrokerFrameFixture, _frame_fixture)
        total += len(f.response_text)
        key = (f.binding_id, f.message.request_id)
        _require(total <= MAX_STATE and key == (row["binding_id"], row["request_id"]) and _digest(row["document"]) == row["digest"])
        fixtures[key] = f
    audit = {r["event_id"]: r for r in rows["worker_audit"]}
    outbox = {r["outbox_id"]: r for r in rows["worker_outbox"]}
    decisions = {r["session_id"]: r for r in rows["broker_frame_decisions"]}

    def take_event(row, event):
        _id(row["audit_id"])
        _id(row["outbox_id"])
        a, o = audit.pop(row["audit_id"], None), outbox.pop(row["outbox_id"], None)
        _require(a is not None and o is not None and a["session_id"] == o["session_id"] == row["session_id"]
                 and a["event_type"] == o["event_type"] == event["event_type"]
                 and a["event"] == o["event"] == _json(event) and o["delivery_status"] == "pending")

    for row in rows["worker_sessions"]:
        _require(row["binding_id"] in bindings and row["spec_id"] in specs)
        b, bf = bindings[row["binding_id"]]
        s, sf = specs[row["spec_id"]]
        _require(row["session_id"] == _worker_session_id(bf["document"])
                 and (row["operation_id"], row["spec_id"], row["broker_request_id"], row["claim_id"], row["ownership_token"])
                 == (b.operation_id, b.spec_id, b.broker_request_id, b.claim_id, b.ownership_token)
                 and row["binding_digest"] == bf["digest"] and row["spec_digest"] == sf["digest"])
        link = _worker_link(b, s, rows)
        _require(link is not None)
        i = link["request"].consent_request.intent
        _clock(ClockSample(row["boot_id"], row["utc_ns"], row["boottime_ns"]))
        _require(row["generation"] == i.lease_generation and row["security_epoch"] == i.security_epoch
                 and row["boot_id"] == clock["boot_id"] and row["utc_ns"] <= clock["utc_ns"] and row["boottime_ns"] <= clock["boottime_ns"])
        _worker_historical_time(link, row, rows)
        _historical_epoch(rows, i.security_epoch, row, success=True)
        take_event(row, _worker_bound_event(row))
        decision = decisions.pop(row["session_id"], None)
        _require(type(row["closed"]) is int and row["closed"] == int(decision is not None))
        if decision is None:
            continue
        _integer(decision["frame_size"])
        _clock(ClockSample(decision["boot_id"], decision["utc_ns"], decision["boottime_ns"]))
        _require(type(decision["trusted"]) is int and decision["trusted"] in (0, 1)
                 and decision["boot_id"] == clock["boot_id"] == row["boot_id"]
                 and row["utc_ns"] <= decision["utc_ns"] <= clock["utc_ns"]
                 and row["boottime_ns"] <= decision["boottime_ns"] <= clock["boottime_ns"])
        if not decision["trusted"]:
            _require(not clock["trusted"] and decision["utc_ns"] == clock["utc_ns"] and decision["boottime_ns"] == clock["boottime_ns"])
        size = decision["frame_size"]
        oversize = size > min(s.max_frame_bytes, s.max_input_bytes)
        if oversize:
            _require(decision["frame_digest"] is None and decision["reason"] == "limit-exceeded" and decision["request_id"] is None)
        else:
            _hex(decision["frame_digest"], (64,))
        if decision["request_id"] is not None:
            _id(decision["request_id"])
        if decision["outcome"] == "prepared":
            _require(decision["reason"] is None and not oversize and decision["trusted"] and _worker_elapsed(s, row, decision))
            _worker_historical_time(link, decision, rows)
            _historical_epoch(rows, i.security_epoch, decision, success=True)
            f = fixtures.get((b.binding_id, decision["request_id"]))
            _require(f is not None and f.message.effect == link["request"].consent_request.effect
                     and f.message.payload_digest == i.payload_digest and _worker_allow(f.message.effect))
            frame = encode_offline_broker_frame(f.message)
            _require(len(frame) == size and hashlib.sha256(frame).hexdigest() == decision["frame_digest"]
                     and decision["response_digest"] == f.response_digest and decision["response_size"] == len(f.response_text)
                     and decision["response_size"] <= min(s.max_response_bytes, s.max_output_bytes))
        else:
            _require(decision["outcome"] == "denied" and decision["reason"] in WORKER_REASONS
                     and decision["response_digest"] is None and decision["response_size"] is None)
            if decision["reason"] in {"invalid-frame", "consent-denied", "quota-denied"}:
                _require(decision["request_id"] is None)
            if decision["reason"] == "fixture-denied":
                _require(decision["request_id"] is not None)
        take_event(decision, _worker_frame_event(row, decision))
    _require(not any((audit, outbox, decisions)))


def _watch_immutable_link(run, rows):
    b_row = next((r for r in rows["worker_bindings"] if r["binding_id"] == run.binding_id), None)
    if b_row is None:
        return None
    binding = _decode_worker(b_row["document"], OfflineWorkerBinding, _worker_binding)
    s_row = next((r for r in rows["worker_specs"] if r["spec_id"] == binding.spec_id), None)
    if s_row is None:
        return None
    spec = _decode_worker(s_row["document"], OfflineWorkerSpec, _worker_spec)
    return _worker_link(binding, spec, rows)


def _watch_link_from_db(con, run):
    # Unlike the worker admission helper, this immutable link remains valid
    # for a settled operation. Tracking never certifies actual termination.
    rows = {t: [dict(r) for r in con.execute(f"SELECT * FROM {t}")]
            for t in (*WORKER_LINK_TABLES, "worker_bindings", "worker_specs")}
    return _watch_immutable_link(run, rows)


def _watch_historical_consent(link, rows, trigger, state=None):
    i = link["request"].consent_request.intent
    cap = next(r for r in rows["capabilities"] if r["capability_id"] == link["request"].consent_request.capability_id)
    decision_id = _decode_consent(cap["document"], OfflineCapability, _capability).decision_id
    revoked = next((r for r in rows["revocations"] if r["decision_id"] == decision_id), None)
    if state is None:
        # Accepted historical events must precede expiry and any strictly
        # earlier revocation; equal clock values do not establish event order.
        if revoked is not None and _watch_time_at_least(trigger, revoked) and (trigger["utc_ns"], trigger["boottime_ns"]) != (revoked["utc_ns"], revoked["boottime_ns"]):
            return False
        return trigger["utc_ns"] < link["admission"]["expires_utc_ns"] and trigger["boottime_ns"] < link["admission"]["expires_boottime_ns"]
    _require(type(state) is dict and set(state) == {"locked", "epoch", "revoked", "generation", "valid"})
    for key in ("locked", "revoked", "valid"):
        _boolean(state[key])
    _integer(state["epoch"])
    _integer(state["generation"])
    anchor = rows["security_history"][0]
    _require(state["epoch"] == anchor["initial_epoch"] and state["locked"] == bool(anchor["initial_locked"]))
    if state["revoked"]:
        _require(revoked is not None and _watch_time_at_least(trigger, revoked) and state["generation"] == min(i.lease_generation + 1, MAX_INT))
    else:
        _require(state["generation"] == i.lease_generation)
        if revoked is not None and _watch_time_at_least(trigger, revoked):
            _require((trigger["utc_ns"], trigger["boottime_ns"]) == (revoked["utc_ns"], revoked["boottime_ns"]))
    eligible = (not state["locked"] and not state["revoked"] and state["epoch"] == i.security_epoch
                and state["generation"] == i.lease_generation < MAX_INT
                and trigger["utc_ns"] < link["admission"]["expires_utc_ns"] and trigger["boottime_ns"] < link["admission"]["expires_boottime_ns"])
    _require(state["valid"] == eligible)
    return eligible


def _validate_watchdogs(rows, clock):
    configs, fixtures, events = {}, {}, {}
    for row in rows["watchdog_configs"]:
        config = _decode_watch(row["document"], OfflineWatchdogConfig, _watch_config)
        _require(config.config_id == row["config_id"] and _digest(row["document"]) == row["digest"])
        configs[config.config_id] = (config, row)
    for row in rows["watch_run_fixtures"]:
        run = _decode_watch(row["document"], OfflineWatchRun, _watch_run)
        _require((run.run_id, run.operation_id) == (row["run_id"], row["operation_id"]) and _digest(row["document"]) == row["digest"])
        fixtures[run.run_id] = run
    for row in rows["watch_event_fixtures"]:
        e = _decode_watch(row["document"], OfflineWatchEvent, _watch_event)
        _require((e.event_id, e.run_id) == (row["event_id"], row["run_id"]) and _digest(row["document"]) == row["digest"])
        events[e.event_id] = (e, row)
    bindings = {r["binding_id"]: _decode_worker(r["document"], OfflineWorkerBinding, _worker_binding) for r in rows["worker_bindings"]}
    specs = {r["spec_id"]: r for r in rows["worker_specs"]}
    requests = {r["broker_request_id"]: _decode_broker(r["document"]) for r in rows["broker_requests"]}
    _watch_seed_links(tuple(fixtures.values()), tuple(e for e, _ in events.values()), configs, bindings, specs, requests)
    histories = {}
    for row in rows["watch_events"]:
        histories.setdefault(row["run_id"], []).append(row)
    stops = {r["run_id"]: r for r in rows["watch_stops"]}
    audits = {r["event_id"]: r for r in rows["watch_audit"]}
    outboxes = {r["outbox_id"]: r for r in rows["watch_outbox"]}
    for raw in rows["watch_runs"]:
        marker = _watch_marker(raw)
        rid = marker["run_id"]
        _require(rid in fixtures)
        run = fixtures[rid]
        config, config_row = configs[run.config_id]
        link = _watch_immutable_link(run, rows)
        _require(link is not None and marker["config_digest"] == config_row["digest"])
        i = link["request"].consent_request.intent
        origin = link["claim_evidence"]["clock"]
        _require(marker["original_claim_clock"] == origin and origin["trusted"]
                 and marker["lease_generation"] == i.lease_generation and marker["security_epoch"] == i.security_epoch)
        registered = marker["registered_clock"]
        _require(registered is not None and _watch_time_at_least(registered, origin) and _watch_time_at_least(clock, registered))
        if not registered["trusted"]:
            _require(not clock["trusted"] and registered["utc_ns"] == clock["utc_ns"] and registered["boottime_ns"] == clock["boottime_ns"])
        replay = {**marker, "last_contact_clock": origin, "pause_clock": None}
        last = registered
        history = sorted(histories.pop(rid, []), key=lambda r: r["ordinal"])
        stop = stops.pop(rid, None)
        cap = next(r for r in rows["capabilities"] if r["capability_id"] == link["request"].consent_request.capability_id)
        decision_id = _decode_consent(cap["document"], OfflineCapability, _capability).decision_id
        revoked = next((r for r in rows["revocations"] if r["decision_id"] == decision_id), None)
        if revoked is not None:
            _require(stop is not None)
            trigger = _check_watch_clock(json.loads(stop["event"])["trigger_clock"])
            if _watch_time_at_least(revoked, registered):
                # Includes equal-clock ambiguity, irrespective of a later
                # global clock latch at the same retained high-water pair.
                _require(_watch_time_at_least(revoked, trigger))
            else:
                _require(_watch_time_at_least(registered, revoked) and stop["at_registration"] == 1
                         and trigger == registered and not history)
        if _watch_due(replay, config, registered, _watch_historical_consent(link, rows, registered)) is not None:
            _require(stop is not None and stop["at_registration"] == 1
                     and marker["registration_stop_id"] == stop["stop_id"] and not history)
            _require(_check_watch_clock(json.loads(stop["event"])["trigger_clock"]) == registered)
        for ordinal, row in enumerate(history, 1):
            fixture = events.get(row["event_id"])
            _require(fixture is not None)
            event, f = fixture
            _require(row["ordinal"] == ordinal and (row["document"], row["digest"]) == (f["document"], f["digest"])
                     and (event.run_id, event.ownership_token, event.lease_generation, event.security_epoch) ==
                     (rid, run.ownership_token, i.lease_generation, i.security_epoch))
            observed = _check_watch_clock(json.loads(row["observed_clock"]))
            _require(_json(observed) == row["observed_clock"] and observed["trusted"] and last["trusted"]
                     and _watch_time_at_least(observed, last) and _watch_time_at_least(clock, observed))
            _require(_watch_due(replay, config, observed, _watch_historical_consent(link, rows, observed)) is None)
            _historical_epoch(rows, i.security_epoch, observed, success=True)
            if event.kind == "heartbeat":
                _require(_watch_deadline(observed, config.disconnect_ns) is not None)
                replay["last_contact_clock"] = observed
            elif event.kind == "pause":
                _require(replay["pause_clock"] is None and _watch_deadline(observed, config.pause_ns) is not None)
                replay["pause_clock"] = observed
            last = observed
        _require((marker["last_contact_clock"], marker["pause_clock"]) == (replay["last_contact_clock"], replay["pause_clock"]))
        _require(type(marker["fenced"]) is int and marker["fenced"] == int(stop is not None))
        if stop is None:
            _require(marker["stop_id"] is None and marker["registration_stop_id"] is None
                     and marker["current_generation"] == marker["lease_generation"] and not marker["checkpoint_required"]
                     and marker["checkpoint_ref"] is None and marker["logical_state"] == ("paused" if replay["pause_clock"] else "tracking"))
            continue
        event = json.loads(stop["event"])
        _require(type(event) is dict)
        trigger = _check_watch_clock(event["trigger_clock"])
        _require(_watch_time_at_least(trigger, last) and _watch_time_at_least(clock, trigger))
        if not trigger["trusted"]:
            _require(not clock["trusted"] and trigger["utc_ns"] == clock["utc_ns"] and trigger["boottime_ns"] == clock["boottime_ns"])
        if stop["security_incident_id"] is not None:
            incident = next((r for r in rows["security_incidents"] if r["incident_id"] == stop["security_incident_id"]), None)
            _require(incident is not None and stop["consent_state"] is None and stop["rejected_event"] is None)
            incident_clock = _history_clock(incident["trigger_clock"])
            if stop["at_registration"]:
                _require(trigger == registered and not history and _watch_time_at_least(trigger, incident_clock))
            else:
                _require(incident["ordinal"] == 1 and trigger == incident_clock)
            reason = "security-locked"
        elif _watch_clock_bad(replay, config, trigger):
            _require(stop["consent_state"] is None)
            valid = False
        else:
            state = json.loads(stop["consent_state"])
            _require(_json(state) == stop["consent_state"])
            valid = _watch_historical_consent(link, rows, trigger, state)
        if stop["security_incident_id"] is None:
            reason = _watch_due(replay, config, trigger, valid)
        if stop["rejected_event"] is not None:
            evidence = json.loads(stop["rejected_event"])
            _require(type(evidence) is dict and set(evidence) == {"event_id", "digest", "kind"}
                     and _json(evidence) == stop["rejected_event"] and not stop["at_registration"]
                     and valid and reason is None)
            fixture = events.get(evidence["event_id"])
            _require(fixture is not None)
            rejected, f = fixture
            _require((evidence["digest"], evidence["kind"]) == (f["digest"], rejected.kind)
                     and (rejected.run_id, rejected.ownership_token, rejected.lease_generation, rejected.security_epoch) ==
                     (rid, run.ownership_token, i.lease_generation, i.security_epoch)
                     and not any(r["event_id"] == rejected.event_id for r in history))
            _require(rejected.kind == "heartbeat" or (rejected.kind == "pause" and replay["pause_clock"] is None))
            duration = config.disconnect_ns if rejected.kind == "heartbeat" else config.pause_ns
            _require(_watch_deadline(trigger, duration) is None)
            reason = "clock-untrusted"
        if stop["security_incident_id"] is None:
            _historical_epoch(rows, marker["security_epoch"], trigger, success=True)
        _require(reason is not None)
        expected = _watch_stop_event(run, config, replay, reason, trigger, stop["audit_id"])
        _require(stop["stop_id"] == marker["stop_id"] == expected["stop_id"] and _json(expected) == stop["event"]
                 and marker["current_generation"] == expected["fenced_generation"] and marker["logical_state"] == expected["logical_state"]
                 and bool(marker["checkpoint_required"]) == expected["checkpoint_required"] and marker["checkpoint_ref"] is None)
        _require(type(stop["at_registration"]) is int and stop["at_registration"] in (0, 1)
                 and (marker["registration_stop_id"] is not None) == bool(stop["at_registration"]))
        if stop["at_registration"]:
            _require(marker["registration_stop_id"] == stop["stop_id"] and not history and trigger == registered)
        _id(stop["audit_id"])
        _id(stop["outbox_id"])
        a, o = audits.pop(stop["audit_id"], None), outboxes.pop(stop["outbox_id"], None)
        _require(a is not None and o is not None and a["run_id"] == o["run_id"] == rid and a["event"] == o["event"] == stop["event"]
                 and o["delivery_status"] == "pending")
    _require(not any((histories, stops, audits, outboxes)))


def _validate_state(con):
    """Check the complete WP1A state, including invariants beyond SQLite FKs.

    This detects malformed or incomplete state, not coherent Core tampering.
    No receipt or new reservation is safe on a partially persisted history.
    """
    tables = ("clock", "security", "windows", "admissions", "tasks", "attempts", "runs",
              "operations", "reservations", "audit", "outbox", "receipt_fixtures", "claims", "inbox", "cursors", "acks",
              "settlement_fixtures", "settlements", "pool_blocks", "principals", "decisions", "capabilities",
              "revocation_fixtures", "revocations", "consent_audit", "consent_outbox", "quota_policies",
              "quota_observations", "quota_requests", "broker_requests", "broker_decisions", "broker_audit", "broker_outbox",
              "broker_capability_uses", "broker_claim_decisions", "broker_claim_audit", "broker_claim_outbox",
              "worker_specs", "worker_bindings", "broker_frame_fixtures", "worker_sessions", "worker_audit", "worker_outbox",
              "broker_frame_decisions", "watchdog_configs", "watch_run_fixtures", "watch_event_fixtures", "watch_runs",
              "watch_events", "watch_stops", "watch_audit", "watch_outbox", *INCIDENT_TABLES)
    rows = {}
    for table in tables:
        _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] <= MAX_ROWS)
        rows[table] = [dict(row) for row in con.execute(f"SELECT * FROM {table}")]
    if not rows["clock"]:
        _require(not any(rows.values()))
        return
    _require(len(rows["clock"]) == len(rows["security"]) == 1)
    clock, security = rows["clock"][0], rows["security"][0]
    _require(clock["singleton"] == security["singleton"] == 1)
    _clock(ClockSample(clock["boot_id"], clock["utc_ns"], clock["boottime_ns"]))
    _integer(security["epoch"])
    for flag in (clock["trusted"], security["locked"]):
        _require(type(flag) is int and flag in (0, 1))
    _validate_security_history(rows, clock, security)
    _validate_consent(rows, clock)
    _validate_quota(rows)
    _validate_broker(rows, clock, security)
    _validate_workers(rows, clock)
    _validate_watchdogs(rows, clock)
    windows = {}
    for row in rows["windows"]:
        w = WindowLimit(**row)
        _window(w)
        windows[w.window_id] = w
    admissions = {}
    total_bounds = 0
    for row in rows["admissions"]:
        _require(all(type(row[k]) is int and row[k] in (0, 1) for k in ("used", "revoked")))
        intent = _decode_intent(row["intent"])
        a = OfflineAdmission(row["admission_id"], intent, row["boot_id"], row["expires_utc_ns"],
                             row["expires_boottime_ns"], row["current_generation"], bool(row["revoked"]))
        _admission(a)
        total_bounds += len(intent.bounds)
        _require(total_bounds <= MAX_ROWS)
        _require(all(b.window_id in windows and windows[b.window_id].pool_id == intent.pool_id for b in intent.bounds))
        admissions[a.admission_id] = (a, bool(row["used"]))
    tasks = {(r["project_id"], r["task_id"]): r for r in rows["tasks"]}
    attempts = {(r["project_id"], r["task_id"], r["attempt_id"]): r for r in rows["attempts"]}
    runs = {r["run_id"]: r for r in rows["runs"]}
    pairs = _event_pairs(rows)
    prepared = {}
    for eid, (audit, outbox, event) in pairs.items():
        if event.get("event_type") == "dispatch.prepared":
            _require(audit["operation_id"] not in prepared)
            prepared[audit["operation_id"]] = (eid, outbox["outbox_id"], event)
    fixtures = {}
    for f in rows["receipt_fixtures"]:
        r = _decode_receipt(f["document"])
        _require(r.event_id == f["event_id"] and _digest(f["document"]) == f["digest"])
        fixtures[r.event_id] = f
    settlement_fixtures = {}
    total_usage = 0
    for f in rows["settlement_fixtures"]:
        s = _decode_settlement(f["document"])
        total_usage += len(s.usage)
        _require(total_usage <= MAX_ROWS and s.settlement_id == f["settlement_id"] and _digest(f["document"]) == f["digest"])
        settlement_fixtures[s.settlement_id] = f
    settlements = {r["operation_id"]: r for r in rows["settlements"]}
    _require(sorted(r["ordinal"] for r in rows["settlements"]) == list(range(1, len(settlements) + 1)))
    blocks = {}
    claims = {r["operation_id"]: r for r in rows["claims"]}
    inbox = {}
    for r in rows["inbox"]:
        inbox.setdefault(r["operation_id"], []).append(r)
    cursors = {r["operation_id"]: r for r in rows["cursors"]}
    deliveries = {r["outbox_id"]: r for r in rows["outbox"]}
    for ack in rows["acks"]:
        _id(ack["ack_id"])
        row = deliveries.pop(ack["outbox_id"], None)
        _require(row is not None and row["delivery_status"] == "delivered" and row["ack_id"] == ack["ack_id"])
    _require(all(r["delivery_status"] == "pending" and r["ack_id"] is None for r in deliveries.values()))
    reservations = {}
    for r in rows["reservations"]:
        _id(r["reservation_id"])
        _integer(r["amount"])
        _require(type(r["is_worker"]) is int and r["is_worker"] in (0, 1))
        _require(r["window_id"] in windows)
        reservations.setdefault(r["operation_id"], {})[r["window_id"]] = (r["amount"], r["is_worker"])
    used = set()
    for r in rows["operations"]:
        i = _decode_intent(r["intent"])
        op = i.operation_id
        key = (i.project_id, i.task_id)
        attempt_key = (*key, i.attempt_id)
        aid = r["admission_id"]
        _require((r["operation_id"], r["project_id"], r["task_id"], r["idempotency_key"], r["run_id"])
                 == (op, *key, i.idempotency_key, i.run_id))
        _require(r["status"] in {"prepared", "claimed"})
        _require(r["intent_digest"] == hashlib.sha256(r["intent"].encode()).hexdigest())
        _require(aid in admissions and aid not in used)
        a, consumed = admissions[aid]
        _require(consumed and a.intent == i and a.current_generation == i.lease_generation)
        used.add(aid)
        # Consume each expected child once, then reject missing or orphan rows.
        _require(key in tasks and attempt_key in attempts and i.run_id in runs)
        _require(tuple(tasks.pop(key).values()) == (*key, "prepared", i.requirement_revision, i.acceptance_revision))
        _require(tuple(attempts.pop(attempt_key).values()) == (*attempt_key, f"agents/{i.task_id}/{i.attempt_id}",
                 "prepared", i.base_commit, i.candidate_commit, i.test_digest))
        _require(tuple(runs.pop(i.run_id).values()) == (i.run_id, *attempt_key, i.worker_id, i.actor_id,
                 i.role, "prepared", i.lease_generation, i.security_epoch))
        expected_bounds = {b.window_id: (b.amount, int(i.role not in MANAGERS)) for b in i.bounds}
        _require(reservations.pop(op, None) == expected_bounds)
        _require(op in prepared)
        eid, oid, event = prepared.pop(op)
        sample = ClockSample(event.get("boot_id"), event.get("utc_ns"), event.get("boottime_ns"))
        _clock(sample)
        _require(sample.boot_id == a.boot_id == clock["boot_id"] and sample.utc_ns <= clock["utc_ns"]
                 and sample.boottime_ns <= clock["boottime_ns"] and sample.utc_ns < a.expires_utc_ns
                 and sample.boottime_ns < a.expires_boottime_ns)
        _historical_epoch(rows, i.security_epoch, asdict(sample), success=True)
        _take_event(pairs, eid, oid, op, _event(i, aid, asdict(sample), eid))
        active = {w.window_id for w in windows.values() if w.pool_id == i.pool_id and w.start_utc_ns <= sample.utc_ns < w.end_utc_ns}
        _require(active == set(expected_bounds))
        claim = claims.pop(op, None)
        chain = inbox.pop(op, [])
        cursor = cursors.pop(op, None)
        settlement = settlements.pop(op, None)
        _require(r["settlement_id"] == (settlement["settlement_id"] if settlement else None))
        if r["status"] == "prepared":
            _require(claim is None and not chain and cursor is None and settlement is None)
            continue
        _require(claim is not None)
        _id(claim["claim_id"])
        claim_time = ClockSample(claim["boot_id"], claim["utc_ns"], claim["boottime_ns"])
        _historical_epoch(rows, i.security_epoch, claim, success=True)
        _clock(claim_time)
        _require(claim_time.boot_id == sample.boot_id and sample.utc_ns <= claim_time.utc_ns <= clock["utc_ns"]
                 and sample.boottime_ns <= claim_time.boottime_ns <= clock["boottime_ns"]
                 and claim_time.utc_ns < a.expires_utc_ns and claim_time.boottime_ns < a.expires_boottime_ns)
        _take_event(pairs, claim["audit_id"], claim["outbox_id"], op, _claim_event(i, aid, claim))
        prior = None
        for record in sorted(chain, key=lambda row: row["sequence"]):
            rr = _decode_receipt(record["document"])
            f = fixtures.get(rr.event_id)
            _require(f is not None and (f["document"], f["digest"]) == (record["document"], record["digest"]))
            _require((record["event_id"], record["operation_id"], record["source"], record["run_id"],
                      record["source_event_id"], record["sequence"]) ==
                     (rr.event_id, op, rr.source, rr.run_id, rr.source_event_id, rr.sequence))
            _receipt_step(rr, i, claim, clock, prior)
            _take_event(pairs, record["audit_id"], record["outbox_id"], op,
                        _result_event(i, aid, claim, rr, record["audit_id"]))
            prior = rr
        if prior is None:
            _require(cursor is None)
        else:
            _require(cursor is not None and tuple(cursor.values()) == (prior.source, prior.run_id, op, prior.sequence, prior.event_id))
        if settlement is not None:
            _require(prior is not None)
            s = _decode_settlement(settlement["document"])
            f = settlement_fixtures.get(s.settlement_id)
            _require(f is not None and (f["document"], f["digest"]) == (settlement["document"], settlement["digest"]))
            _require((settlement["settlement_id"], settlement["receipt_event_id"]) == (s.settlement_id, s.receipt_event_id))
            outcome = _settlement_outcome(s, i, prior)
            _require(settlement["outcome"] == outcome)
            _take_event(pairs, settlement["audit_id"], settlement["outbox_id"], op,
                        _settlement_event(i, aid, claim, prior, s, outcome, settlement))
            if outcome == "overrun":
                first = blocks.get(i.pool_id)
                order = (settlement["ordinal"], s.settlement_id)
                blocks[i.pool_id] = order if first is None else min(first, order)
    _require(not any((tasks, attempts, runs, reservations, pairs, prepared, claims, inbox, cursors, settlements)))
    _require({r["pool_id"]: r["settlement_id"] for r in rows["pool_blocks"]} == {p: s[1] for p, s in blocks.items()})
    accounting = _accounting(rows["windows"], rows["reservations"], rows["settlements"])
    for window_id, totals in accounting.items():
        w = windows[window_id]
        if totals["has_reservation"]:
            _require(totals["spent"] + totals["reserved_total"] <= w.cap)
        if totals["has_worker"]:
            _require(totals["worker_spent"] + totals["reserved_worker"] <= w.cap - w.manager_reserve)
    _require(used == {aid for aid, (_, consumed) in admissions.items() if consumed})


def _checkpoint_binding(binding):
    _require(type(binding) is OfflineCheckpointBinding)
    _hex(binding.commit, (40, 64))
    _hex(binding.settings_digest, (64,))
    for rev in (binding.requirement_revision, binding.acceptance_revision, binding.policy_revision, binding.consent_revision):
        _ascii(rev)
    _require(binding.requirement_revision == binding.acceptance_revision == REVISION)


def _checkpoint_path_value(value):
    _require(type(value) is str or isinstance(value, Path))
    raw = str(value)
    _require(raw and len(raw.encode("utf-8")) <= 4096 and all(ord(c) >= 32 and not 127 <= ord(c) <= 159 for c in raw))
    path = checked(value)
    _require(len(str(path).encode("utf-8")) <= 4096)
    return path


def _checkpoint_manifest(expected):
    _require(type(expected) is OfflineCheckpointManifest)
    _id(expected.checkpoint_id)
    _require(type(expected.schema_version) is int and expected.schema_version == SCHEMA_VERSION)
    _require(type(expected.authority_kind) is str and expected.authority_kind == "offline-synthetic")
    for path in (expected.workspace, expected.source_db_path, expected.backup_path):
        _require(type(path) is str and str(_checkpoint_path_value(path)) == path)
    _checkpoint_binding(expected.binding)
    _hex(expected.backup_sha256, (64,))
    _hex(expected.state_sha256, (64,))
    _integer(expected.size_bytes)
    _require(0 < expected.size_bytes <= MAX_STATE)


def _checkpoint_metadata(checkpoint_id, workspace, source, backup, binding, state_digest):
    return {"checkpoint_id": checkpoint_id, "workspace": str(workspace), "source_db_path": str(source),
            "backup_path": str(backup), "schema_version": SCHEMA_VERSION, "authority_kind": "offline-synthetic",
            "binding": asdict(binding), "state_sha256": state_digest}


def _remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise LedgerStorageError("offline checkpoint storage failed")
    return seconds


@contextmanager
def _checkpoint_errors():
    try:
        yield
    except (ValueError, TypeError, KeyError, RecursionError, UnicodeError):
        raise LedgerRejected("offline checkpoint rejected") from None
    except sqlite3.Error as exc:
        code = getattr(exc, "sqlite_errorcode", None)
        if type(code) is int and code & 255 in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
            raise LedgerRejected("offline checkpoint rejected") from None
        raise LedgerStorageError("offline checkpoint storage failed") from None
    except OSError:
        raise LedgerStorageError("offline checkpoint storage failed") from None


def _private_stat(info, *, links=1):
    _require(stat.S_ISREG(info.st_mode) and info.st_nlink == links and info.st_uid == os.geteuid()
             and stat.S_IMODE(info.st_mode) == 0o600)


def _inode(info):
    return (info.st_dev, info.st_ino)


def _checkpoint_sidecars(path):
    for suffix in ("-journal", "-wal", "-shm"):
        _require(absent(Path(str(path) + suffix)))


def _checkpoint_file(path, deadline, identity=None):
    _require(not absent(path))
    info = path.lstat()
    _private_stat(info)
    _require(0 < info.st_size <= MAX_STATE and (identity is None or _inode(info) == identity))
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        opened = os.fstat(stream.fileno())
        _private_stat(opened)
        _require(_inode(opened) == _inode(info) and opened.st_size == info.st_size)
        digest = hashlib.sha256()
        header = stream.read(100)
        _require(header.startswith(b"SQLite format 3\0") and header[18:20] == b"\1\1"
                 and int.from_bytes(header[68:72], "big") == APP_ID and int.from_bytes(header[60:64], "big") == SCHEMA_VERSION)
        digest.update(header)
        size = len(header)
        while True:
            _remaining(deadline)
            part = stream.read(1024 * 1024)
            if not part:
                break
            size += len(part)
            _require(size <= MAX_STATE)
            digest.update(part)
        final = os.fstat(stream.fileno())
        _private_stat(final)
        _require(_inode(final) == _inode(info) and size == info.st_size == final.st_size)
    _require(_inode(path.lstat()) == _inode(info))
    _checkpoint_sidecars(path)
    return digest.hexdigest(), size


def _checkpoint_connect(path, deadline, *, write=False):
    return sqlite3.connect(path.as_uri() + ("?mode=rw" if write else "?mode=ro"), uri=True,
                           timeout=min(_remaining(deadline), 0.25))


def _checkpoint_config(con, deadline):
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys=ON")
    con.execute("PRAGMA trusted_schema=OFF")
    con.execute("PRAGMA temp_store=MEMORY")
    _require(con.execute("PRAGMA foreign_keys").fetchone()[0] == 1)
    _require(con.execute("PRAGMA trusted_schema").fetchone()[0] == 0)
    con.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)


def _checkpoint_pages(con):
    page_size = con.execute("PRAGMA page_size").fetchone()[0]
    count = con.execute("PRAGMA page_count").fetchone()[0]
    _require(type(page_size) is int and page_size > 0 and type(count) is int and 0 <= count <= MAX_STATE // page_size)
    return page_size


def _checkpoint_validate(con, workspace, source, deadline, metadata=None):
    _remaining(deadline)
    _checkpoint_pages(con)
    _require(con.execute("PRAGMA application_id").fetchone()[0] == APP_ID)
    _require(con.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION)
    expected = SCHEMA + ((CHECKPOINT_SCHEMA,) if metadata is not None else ())
    _require(tuple(r[0] for r in con.execute("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY rowid")) == expected)
    _require([tuple(r) for r in con.execute("SELECT * FROM scope")] == [(str(workspace), str(source), "offline-synthetic")])
    _require([tuple(r) for r in con.execute("PRAGMA integrity_check")] == [("ok",)])
    _require(con.execute("PRAGMA foreign_key_check").fetchone() is None)
    if metadata is not None:
        _require([tuple(r) for r in con.execute("SELECT * FROM checkpoint_metadata")] == [(1, _json(metadata))])
    _validate_state(con)
    _remaining(deadline)


def _checkpoint_digest(con, deadline):
    """Canonical, logical SQL state, excluding the artifact-only metadata."""
    digest = hashlib.sha256()
    tables = [r[0] for r in con.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
              if r[0] != "checkpoint_metadata"]
    for table in tables:
        cur = con.execute(f'SELECT * FROM "{table}"')  # Exact schema validated before reaching this query.
        digest.update((_json([table, [d[0] for d in cur.description]]) + "\n").encode())
        rows = []
        for row in cur:
            _remaining(deadline)
            rows.append(_json(tuple(row)))
            _require(len(rows) <= MAX_ROWS)
        for row in sorted(rows):
            _remaining(deadline)
            digest.update((row + "\n").encode())
    return digest.hexdigest()


def _checkpoint_blockers(con):
    blockers = set()
    if con.execute("SELECT 1 FROM security WHERE locked=1").fetchone():
        blockers.add("security-locked")
        if _untracked_claims(con):
            blockers.add("unverified-untracked-termination")
    if con.execute("SELECT 1 FROM clock WHERE trusted=0").fetchone():
        blockers.add("clock-untrusted")
    if con.execute("SELECT 1 FROM operations AS o LEFT JOIN settlements AS s ON o.settlement_id=s.settlement_id WHERE s.outcome IS NULL OR s.outcome!='settled'").fetchone():
        blockers.add("unsettled-operation")
    if con.execute("SELECT 1 FROM pool_blocks LIMIT 1").fetchone():
        blockers.add("pool-overrun")
    if con.execute("SELECT 1 FROM watch_runs LIMIT 1").fetchone():
        blockers.add("unverified-watch-termination")
    return blockers


class Ledger:
    """A local offline-synthetic ledger, with no capability to execute effects."""

    def __init__(self, workspace: str | Path, db_path: str | Path, *, initialize: bool = False):
        _boolean(initialize)
        try:
            self.workspace = checked(workspace)
            self.db = checked(db_path, self.workspace)
            if initialize:
                with self._live_guard(create=True, write=True) as (fd, deadline):
                    with self._transaction_guarded(fd, deadline, create=True):
                        pass
            else:
                with self._transaction(write=False):
                    pass
        except (ValueError, TypeError):
            raise LedgerRejected("offline ledger rejected") from None
        except OSError:
            raise LedgerStorageError("offline ledger storage failed") from None

    def _check_structure(self, *, new=False):
        """Only pathname structure and stat metadata, never file contents/sidecars."""
        _require(checked(self.workspace) == self.workspace and checked(self.db, self.workspace) == self.db)
        _require(self.db != self.workspace and ".git" not in self.db.relative_to(self.workspace).parts)
        parent = self.workspace
        for part in self.db.relative_to(self.workspace).parts:
            if absent(parent):
                _require(new)
                break
            info = parent.lstat()
            _require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o022)
            _require(absent(parent / ".git"))
            if parent == self.db.parent:
                _require(stat.S_IMODE(info.st_mode) == 0o700)
            parent /= part
        if absent(self.db):
            _require(new)
            return None
        info = self.db.lstat()
        self._check_live_stat(info)
        return info

    @staticmethod
    def _check_live_stat(info):
        _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
                 and stat.S_IMODE(info.st_mode) == 0o600 and info.st_size <= MAX_STATE)

    def _check_live_inode(self, fd):
        info = self._check_structure()
        opened = os.fstat(fd)
        self._check_live_stat(opened)
        _require(_inode(info) == _inode(opened))
        return opened

    def _check_path(self, fd, *, empty=False):
        """Full pre-SQLite checks under the cooperative live inode guard."""
        info = self._check_live_inode(fd)
        for suffix in ("-journal", "-wal", "-shm"):
            _require(absent(Path(str(self.db) + suffix)))
        if empty:
            _require(info.st_size == 0)
            return
        regular(info, MAX_STATE)
        header = os.pread(fd, 100, 0)
        _require(header.startswith(b"SQLite format 3\0") and header[18:20] == b"\1\1"
                 and int.from_bytes(header[68:72], "big") == APP_ID
                 and int.from_bytes(header[60:64], "big") == SCHEMA_VERSION)

    @contextmanager
    def _live_guard(self, *, write, create=False, deadline=None):
        """Serialize cooperating Core threads/processes through SQLite close.

        The local mutex is needed independently of flock: closing any fd of
        a live inode in the same process can release SQLite POSIX record locks.
        The inode lock is advisory, not hostile-process isolation.
        """
        if fcntl is None:
            raise LedgerStorageError("offline ledger storage failed")
        if deadline is None:
            deadline = time.monotonic() + _LIVE_TIMEOUT
        if not _LIVE_MUTEX.acquire(timeout=_remaining(deadline)):
            raise LedgerStorageError("offline ledger storage failed")
        fd = None
        locked = False
        try:
            _remaining(deadline)
            info = self._check_structure(new=create)
            if create:
                _require(write and info is None)
                # With no live inode, there is no cooperating writer journal
                # to wait for. Preserve the original no-write refusal for
                # arbitrary existing sidecars before creating any directory or DB.
                for suffix in ("-journal", "-wal", "-shm"):
                    _require(absent(Path(str(self.db) + suffix)))
                parent = self.workspace
                for part in self.db.parent.relative_to(self.workspace).parts:
                    parent /= part
                    parent.mkdir(mode=0o700, exist_ok=True)
                _require(self._check_structure(new=True) is None)
                fd = os.open(self.db, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
                info = self.db.lstat()
            else:
                fd = os.open(self.db, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            opened = os.fstat(fd)
            self._check_live_stat(opened)
            _require(_inode(opened) == _inode(info) and not os.get_inheritable(fd))
            mode = fcntl.LOCK_EX if write else fcntl.LOCK_SH
            while True:
                _remaining(deadline)
                try:
                    fcntl.flock(fd, mode | fcntl.LOCK_NB)
                    locked = True
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                        raise LedgerStorageError("offline ledger storage failed") from None
                    time.sleep(min(0.01, _remaining(deadline)))
            # A cooperating writer's legitimate rollback journal is gone
            # before this check. An arbitrary sidecar is still a hard denial.
            self._check_path(fd, empty=create)
            _remaining(deadline)
            yield fd, deadline
        finally:
            try:
                if fd is not None:
                    try:
                        if locked:
                            fcntl.flock(fd, fcntl.LOCK_UN)
                    finally:
                        os.close(fd)
            finally:
                _LIVE_MUTEX.release()

    def _checkpoint_destination(self, value, *, create):
        path = _checkpoint_path_value(value)
        _require(_checkpoint_path_value(self.workspace) == self.workspace and _checkpoint_path_value(self.db) == self.db)
        _require(path.is_relative_to(self.workspace) and path != self.workspace
                 and path.parent not in {self.workspace, self.db.parent}
                 and ".git" not in path.relative_to(self.workspace).parts
                 and not path.name.endswith(("-wal", "-shm", "-journal")))
        parent = self.workspace
        for part in path.relative_to(self.workspace).parts:
            _require(not absent(parent))
            info = parent.lstat()
            _require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
                     and not info.st_mode & 0o022 and absent(parent / ".git"))
            if parent == path.parent:
                _require(stat.S_IMODE(info.st_mode) == 0o700)
            parent /= part
        _checkpoint_sidecars(path)
        if absent(path):
            _require(create)
        else:
            _private_stat(path.lstat())
            if create:
                raise LedgerConflict("offline checkpoint conflict")
        return path

    @contextmanager
    def _checkpoint_live(self, deadline):
        with self._live_guard(write=False, deadline=deadline) as (fd, deadline):
            self._check_live_inode(fd)
            with closing(_checkpoint_connect(self.db, deadline)) as con:
                _checkpoint_config(con, deadline)
                con.execute("BEGIN")
                # Force the first read now, pinning the same read transaction used
                # for validation, state digest, and SQLite's backup source.
                con.execute("SELECT count(*) FROM sqlite_schema").fetchone()
                _checkpoint_validate(con, self.workspace, self.db, deadline)
                yield con

    def create_offline_checkpoint(self, backup_path: str | Path, checkpoint_id: str,
                                  binding: OfflineCheckpointBinding) -> OfflineCheckpointManifest:
        deadline = time.monotonic() + CHECKPOINT_TIMEOUT
        with _checkpoint_errors():
            _id(checkpoint_id)
            _checkpoint_binding(binding)
            path = self._checkpoint_destination(backup_path, create=True)
            temp = path.parent / (".checkpoint-" + uuid4().hex + ".tmp")
            identity = None
            fd = None
            try:
                with self._checkpoint_live(deadline) as source:
                    state_digest = _checkpoint_digest(source, deadline)
                    metadata = _checkpoint_metadata(checkpoint_id, self.workspace, self.db, path, binding, state_digest)
                    # Only this exclusively created sibling is writable.
                    _checkpoint_sidecars(temp)
                    fd = os.open(temp, os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_RDWR, 0o600)
                    identity = _inode(os.fstat(fd))
                    os.fchmod(fd, 0o600)
                    _private_stat(os.fstat(fd))
                    _require(_inode(temp.lstat()) == identity and os.fstat(fd).st_size == 0)
                    with closing(_checkpoint_connect(temp, deadline, write=True)) as target:
                        _checkpoint_config(target, deadline)
                        def progress(status, remaining, total):
                            _remaining(deadline)
                            if status not in (sqlite3.SQLITE_OK, sqlite3.SQLITE_DONE, sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                                raise LedgerStorageError("offline checkpoint storage failed")
                            if total < 0 or total > MAX_STATE // _checkpoint_pages_size:
                                raise LedgerStorageError("offline checkpoint storage failed")

                        _checkpoint_pages_size = _checkpoint_pages(source)
                        # A real SQLite backup API call, never a raw live copy.
                        try:
                            source.backup(target, pages=64, progress=progress, sleep=0.02)
                        except Exception:
                            raise LedgerStorageError("offline checkpoint storage failed") from None
                        _remaining(deadline)
                        _require(target.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete")
                        page_size = _checkpoint_pages(target)
                        target.execute(f"PRAGMA max_page_count={MAX_STATE // page_size}")
                        _checkpoint_validate(target, self.workspace, self.db, deadline)
                        _require(_checkpoint_digest(target, deadline) == state_digest)
                        with target:
                            target.execute(CHECKPOINT_SCHEMA)
                            target.execute("INSERT INTO checkpoint_metadata VALUES (1,?)", (_json(metadata),))
                        _checkpoint_validate(target, self.workspace, self.db, deadline, metadata)
                        _require(_checkpoint_digest(target, deadline) == state_digest)
                _private_stat(os.fstat(fd))
                _require(_inode(temp.lstat()) == identity)
                os.fsync(fd)
                backup_digest, size = _checkpoint_file(temp, deadline, identity)
                # Last prepublication path validation; os.link alone decides
                # the atomic no-overwrite race, not an exists() precheck.
                self._checkpoint_destination(path, create=True)
                _remaining(deadline)
                try:
                    os.link(temp, path, follow_symlinks=False)
                except FileExistsError:
                    raise LedgerConflict("offline checkpoint conflict") from None
                # From now on, any error is ambiguous publication, never a
                # reason to remove the destination or retry it automatically.
                try:
                    published = path.lstat()
                    _private_stat(published, links=2)
                    _require(_inode(published) == identity == _inode(temp.lstat()))
                    temp.unlink()
                    identity = None
                    parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                    try:
                        os.fsync(parent_fd)
                    finally:
                        os.close(parent_fd)
                    _require(_checkpoint_file(path, deadline, _inode(published)) == (backup_digest, size))
                except Exception:
                    raise LedgerStorageError("offline checkpoint storage failed") from None
                return OfflineCheckpointManifest(checkpoint_id, str(self.workspace), str(self.db), str(path),
                                                 SCHEMA_VERSION, "offline-synthetic", binding, backup_digest, state_digest, size)
            finally:
                if fd is not None:
                    os.close(fd)
                if identity is not None and not absent(temp):
                    if _inode(temp.lstat()) != identity:
                        raise LedgerStorageError("offline checkpoint storage failed")
                    temp.unlink()

    def verify_offline_checkpoint(self, backup_path: str | Path, expected: OfflineCheckpointManifest) -> dict:
        deadline = time.monotonic() + CHECKPOINT_TIMEOUT
        with _checkpoint_errors():
            _checkpoint_manifest(expected)
            path = self._checkpoint_destination(backup_path, create=False)
            _require((str(self.workspace), str(self.db), str(path)) == (expected.workspace, expected.source_db_path, expected.backup_path))
            metadata = _checkpoint_metadata(expected.checkpoint_id, self.workspace, self.db, path, expected.binding, expected.state_sha256)
            _require(_checkpoint_file(path, deadline) == (expected.backup_sha256, expected.size_bytes))
            with closing(_checkpoint_connect(path, deadline)) as backup:
                _checkpoint_config(backup, deadline)
                backup.execute("BEGIN")
                backup.execute("SELECT count(*) FROM sqlite_schema").fetchone()
                _checkpoint_validate(backup, self.workspace, self.db, deadline, metadata)
                _require(_checkpoint_digest(backup, deadline) == expected.state_sha256)
                blockers = _checkpoint_blockers(backup)
            _require(_checkpoint_file(path, deadline) == (expected.backup_sha256, expected.size_bytes))
            with self._checkpoint_live(deadline) as live:
                live_matches = _checkpoint_digest(live, deadline) == expected.state_sha256
                blockers |= _checkpoint_blockers(live)
            if not live_matches:
                blockers.add("live-state-diverged")
            _remaining(deadline)
            return {"checkpoint_id": expected.checkpoint_id, "backup_valid": True, "live_matches": live_matches,
                    "status": "blocked" if blockers else "verified", "blockers": sorted(blockers),
                    "recovery_allowed": False, "dispatch_allowed": False}

    @contextmanager
    def _transaction(self, *, create=False, write=True):
        try:
            with self._live_guard(create=create, write=write) as (fd, deadline):
                with self._transaction_guarded(fd, deadline, create=create, write=write) as con:
                    yield con
        except (ValueError, TypeError, KeyError, RecursionError):
            raise LedgerRejected("offline ledger rejected") from None
        except (sqlite3.Error, OSError):
            raise LedgerStorageError("offline ledger storage failed") from None

    @contextmanager
    def _transaction_guarded(self, fd, deadline, *, create=False, write=True):
        """SQLite work with an already-held local mutex and inode flock."""
        try:
            mode = "rw" if write else "ro"
            self._check_live_inode(fd)
            with closing(sqlite3.connect(self.db.as_uri() + "?mode=" + mode, uri=True, timeout=min(1, _remaining(deadline)))) as con:
                con.row_factory = sqlite3.Row
                con.execute("PRAGMA foreign_keys=ON")
                con.execute("PRAGMA trusted_schema=OFF")
                con.execute("PRAGMA temp_store=MEMORY")
                _require(con.execute("PRAGMA foreign_keys").fetchone()[0] == 1)
                _require(con.execute("PRAGMA trusted_schema").fetchone()[0] == 0)
                if write:
                    size = con.execute("PRAGMA page_size").fetchone()[0]
                    con.execute(f"PRAGMA max_page_count={MAX_STATE // size}")
                con.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                scope = (str(self.workspace), str(self.db), "offline-synthetic")
                with con:
                    if create:
                        con.execute(f"PRAGMA application_id={APP_ID}")
                        con.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
                        for statement in SCHEMA:
                            con.execute(statement)
                        con.execute("INSERT INTO scope VALUES (?,?,?)", scope)
                    else:
                        _require(con.execute("PRAGMA application_id").fetchone()[0] == APP_ID)
                        _require(con.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION)
                        _require(tuple(r[0] for r in con.execute("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY rowid")) == SCHEMA)
                        _require([tuple(r) for r in con.execute("SELECT * FROM scope")] == [scope])
                        _require([tuple(r) for r in con.execute("PRAGMA integrity_check")] == [("ok",)])
                        _require(con.execute("PRAGMA foreign_key_check").fetchone() is None)
                        _validate_state(con)
                    yield con
                    if write:
                        # Explicitly separate durability failures from rejection
                        # of the request, including failures at commit itself.
                        try:
                            con.commit()
                        except Exception:
                            raise LedgerStorageError("offline ledger storage failed") from None
        except (ValueError, TypeError, KeyError, RecursionError):
            raise LedgerRejected("offline ledger rejected") from None
        except (sqlite3.Error, OSError):
            raise LedgerStorageError("offline ledger storage failed") from None

    def _seed_offline_fixture(self, *, clock: ClockSample, windows: tuple[WindowLimit, ...],
                              admissions: tuple[OfflineAdmission, ...], security_epoch: int = 1,
                              locked: bool = False, receipts: tuple[OfflineReceipt, ...] = (),
                              settlements: tuple[OfflineSettlement, ...] = (),
                              principals: tuple[OfflinePrincipal, ...] = (),
                              decisions: tuple[OfflineConsentDecision, ...] = (),
                              capabilities: tuple[OfflineCapability, ...] = (),
                              revocations: tuple[OfflineRevocation, ...] = (),
                              quota_policies: tuple[OfflineQuotaPolicy, ...] = (),
                              quota_observations: tuple[OfflineQuotaObservation, ...] = (),
                              quota_requests: tuple[OfflineQuotaRequest, ...] = (),
                              broker_requests: tuple[OfflineBrokerRequest, ...] = (),
                              worker_specs: tuple[OfflineWorkerSpec, ...] = (),
                              worker_bindings: tuple[OfflineWorkerBinding, ...] = (),
                              broker_frames: tuple[OfflineBrokerFrameFixture, ...] = (),
                              watchdog_configs: tuple[OfflineWatchdogConfig, ...] = (),
                              watch_runs: tuple[OfflineWatchRun, ...] = (),
                              watch_events: tuple[OfflineWatchEvent, ...] = (),
                              security_incidents: tuple[OfflineSecurityIncident, ...] = ()) -> None:
        _clock(clock)
        _integer(security_epoch)
        _boolean(locked)
        _tuple(security_incidents, OfflineSecurityIncident)
        for incident in security_incidents:
            _incident(incident)
        _require(len({i.incident_id for i in security_incidents}) == len(security_incidents))
        _tuple(windows, WindowLimit)
        _tuple(admissions, OfflineAdmission)
        _tuple(receipts, OfflineReceipt)
        _tuple(settlements, OfflineSettlement)
        _tuple(broker_requests, OfflineBrokerRequest)
        _tuple(worker_specs, OfflineWorkerSpec)
        _tuple(worker_bindings, OfflineWorkerBinding)
        _tuple(broker_frames, OfflineBrokerFrameFixture)
        watch_bytes = 0
        for records, cls, validate in ((watchdog_configs, OfflineWatchdogConfig, _watch_config),
                                       (watch_runs, OfflineWatchRun, _watch_run), (watch_events, OfflineWatchEvent, _watch_event)):
            _tuple(records, cls)
            for record in records:
                validate(record)
                watch_bytes += len(_json(asdict(record)).encode())
                _require(watch_bytes <= MAX_STATE)
        _require(len({c.config_id for c in watchdog_configs}) == len(watchdog_configs))
        for spec in worker_specs:
            _worker_spec(spec)
        for binding in worker_bindings:
            _worker_binding(binding)
        total_response = 0
        for frame in broker_frames:
            _frame_fixture(frame)
            total_response += len(frame.response_text)
            _require(total_response <= MAX_STATE)
        _require(len({s.spec_id for s in worker_specs}) == len(worker_specs))
        for field in ("binding_id", "operation_id", "ownership_token"):
            _require(len({getattr(b, field) for b in worker_bindings}) == len(worker_bindings))
        _require(len({(f.binding_id, f.message.request_id) for f in broker_frames}) == len(broker_frames))
        broker_bounds = 0
        for req in broker_requests:
            _broker_request(req)
            broker_bounds += sum(len(i.bounds) for i in _broker_intents(req))
            _require(broker_bounds <= MAX_ROWS)
        _require(len({r.broker_request_id for r in broker_requests}) == len(broker_requests))
        _watch_seed_links(watch_runs, watch_events, {c.config_id: c for c in watchdog_configs},
                          {b.binding_id: b for b in worker_bindings}, {s.spec_id: s for s in worker_specs},
                          {r.broker_request_id: r for r in broker_requests})
        broker_scope = _broker_scope(broker_requests)
        consent_records = tuple(zip(CONSENT_FIXTURES, (principals, decisions, capabilities, revocations)))
        quota_records = tuple(zip(QUOTA_FIXTURES, (quota_policies, quota_observations, quota_requests)))
        quota_bounds = 0
        for (_, key, secondary, cls, validate), records in quota_records:
            _tuple(records, cls)
            for record in records:
                if cls is OfflineQuotaRequest:
                    _require(type(record.intent) is DispatchIntent)
                    _tuple(record.intent.bounds, ReservationBound, nonempty=True)
                    quota_bounds += len(record.intent.bounds)
                    _require(quota_bounds <= MAX_ROWS)
                validate(record)
            _require(len({getattr(r, key) for r in records}) == len(records))
            if secondary is not None:
                _require(len({getattr(r, secondary) for r in records}) == len(records))
        consent_bounds = 0
        for (_, key, cls, validate), records in consent_records:
            _tuple(records, cls)
            for record in records:
                if cls in (OfflineConsentDecision, OfflineCapability):
                    _require(type(record.intent) is DispatchIntent)
                    _tuple(record.intent.bounds, ReservationBound, nonempty=True)
                    consent_bounds += len(record.intent.bounds)
                    _require(consent_bounds <= MAX_ROWS)
                validate(record)
            _require(len({getattr(r, key) for r in records}) == len(records))
        total_usage = 0
        for s in settlements:
            _tuple(s.usage, ReservationBound, nonempty=True)
            total_usage += len(s.usage)
            _require(total_usage <= MAX_ROWS)
            _offline_settlement(s)
        _require(len({s.settlement_id for s in settlements}) == len(settlements))
        # Bound aggregate work before materializing any serialized admissions.
        total_bounds = 0
        for a in admissions:
            _require(type(a.intent) is DispatchIntent)
            _tuple(a.intent.bounds, ReservationBound, nonempty=True)
            total_bounds += len(a.intent.bounds)
            _require(total_bounds <= MAX_ROWS)
        for w in windows:
            _window(w)
        by_id = {w.window_id: w for w in windows}
        _require(len(by_id) == len(windows))
        for a in admissions:
            _admission(a)
            _require(all(b.window_id in by_id and by_id[b.window_id].pool_id == a.intent.pool_id for b in a.intent.bounds))
            _require(not _broker_overlap(broker_scope, a.intent, a.admission_id))
        _require(len({a.admission_id for a in admissions}) == len(admissions))
        for r in receipts:
            _offline_receipt(r)
        _require(len({r.event_id for r in receipts}) == len(receipts))
        # All string fields and aggregate counts were bounded before serialization.
        receipt_docs = [(r.event_id, _json(asdict(r))) for r in receipts]
        with self._transaction() as con:
            _require(all(con.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone() is None
                         for table in ("clock", "security", "windows", "admissions", "operations", "tasks")))
            con.execute("INSERT INTO clock VALUES (1,?,?,?,1)", (clock.boot_id, clock.utc_ns, clock.boottime_ns))
            con.execute("INSERT INTO security VALUES (1,?,?)", (security_epoch, locked))
            initial_clock = _json({**asdict(clock), "trusted": True})
            if con.execute("INSERT INTO security_history VALUES (1,?,?,?,0,NULL)", (security_epoch, locked, initial_clock)).rowcount != 1:
                raise LedgerStorageError("offline ledger storage failed")
            for incident in security_incidents:
                doc = _json(asdict(incident))
                if con.execute("INSERT INTO security_incident_fixtures VALUES (?,?,?)", (incident.incident_id, doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            con.executemany("INSERT INTO windows VALUES (?,?,?,?,?,?,?,?,?)", [tuple(asdict(w).values()) for w in windows])
            con.executemany("INSERT INTO admissions VALUES (?,?,?,?,?,?,?,0)", [
                (a.admission_id, _document(a.intent), a.boot_id, a.expires_utc_ns,
                 a.expires_boottime_ns, a.current_generation, a.revoked) for a in admissions])
            con.executemany("INSERT INTO receipt_fixtures VALUES (?,?,?)", [(eid, doc, _digest(doc)) for eid, doc in receipt_docs])
            for s in settlements:
                doc = _json(asdict(s))
                con.execute("INSERT INTO settlement_fixtures VALUES (?,?,?)", (s.settlement_id, doc, _digest(doc)))
            for (table, key, cls, _), records in consent_records:
                for record in records:
                    doc = _json(asdict(record))
                    initial = (getattr(record, key), doc, _digest(doc))
                    if cls is OfflineConsentDecision:
                        con.execute("INSERT INTO decisions VALUES (?,?,?,?,0,NULL)", (*initial, record.generation))
                    else:
                        con.execute(f"INSERT INTO {table} VALUES (?,?,?)", initial)
            for (table, key, secondary, _, _), records in quota_records:
                for record in records:
                    doc = _json(asdict(record))
                    values = (getattr(record, key), doc, _digest(doc))
                    if secondary is None:
                        con.execute(f"INSERT INTO {table} VALUES (?,?,?)", values)
                    else:
                        con.execute(f"INSERT INTO {table} VALUES (?,?,?,?)", (values[0], getattr(record, secondary), *values[1:]))
            for request in broker_requests:
                doc = _json(asdict(request))
                if con.execute("INSERT INTO broker_requests VALUES (?,?,?,?)", (request.broker_request_id, _broker_admission(doc), doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            for spec in worker_specs:
                doc = _json(asdict(spec))
                if con.execute("INSERT INTO worker_specs VALUES (?,?,?)", (spec.spec_id, doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            for binding in worker_bindings:
                doc = _json(asdict(binding))
                if con.execute("INSERT INTO worker_bindings VALUES (?,?,?,?,?)", (binding.binding_id, binding.operation_id,
                                binding.ownership_token, doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            for fixture in broker_frames:
                doc = _json(asdict(fixture))
                if con.execute("INSERT INTO broker_frame_fixtures VALUES (?,?,?,?)", (fixture.binding_id, fixture.message.request_id,
                                doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            for config in watchdog_configs:
                doc = _json(asdict(config))
                if con.execute("INSERT INTO watchdog_configs VALUES (?,?,?)", (config.config_id, doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            for run in watch_runs:
                doc = _json(asdict(run))
                if con.execute("INSERT INTO watch_run_fixtures VALUES (?,?,?,?)", (run.run_id, run.operation_id, doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            for event in watch_events:
                doc = _json(asdict(event))
                if con.execute("INSERT INTO watch_event_fixtures VALUES (?,?,?,?)", (event.event_id, event.run_id, doc, _digest(doc))).rowcount != 1:
                    raise LedgerStorageError("offline ledger storage failed")
            with _mutation(con, growth=True):
                pass

    def evaluate_offline_quota(self, request: OfflineQuotaRequest) -> dict:
        _quota_request(request)
        with self._transaction(write=False) as con:
            return self._evaluate_quota(con, request)

    @staticmethod
    def _evaluate_quota(con, request, evidence=None, *, own_hold=None):
            result = {"status": "denied", "request_id": request.request_id, "warning_window_ids": [], "dispatch_allowed": False}
            doc = _json(asdict(request))
            seeded = con.execute("SELECT document,digest FROM quota_requests WHERE request_id=?", (request.request_id,)).fetchone()
            if evidence is not None and seeded is not None:
                evidence["quota_request_digest"] = seeded["digest"]
            if seeded is None or tuple(seeded) != (doc, _digest(doc)):
                return result
            policy_row = con.execute("SELECT document,digest FROM quota_policies WHERE policy_id=?", (request.policy_id,)).fetchone()
            if policy_row is None:
                return result
            if evidence is not None:
                evidence["policy_digest"] = policy_row["digest"]
            policy = _decode_quota(policy_row[0], OfflineQuotaPolicy, _quota_policy)
            i = request.intent
            if own_hold is not None:
                _require(own_hold == {b.window_id: b.amount for b in i.bounds})
            if ((policy.pool_id, policy.provider_id, policy.model_id, policy.policy_revision) !=
                    (i.pool_id, request.provider_id, request.model_id, i.policy_revision)
                    or request.requires_extra_paid_api or i.role == "assistant"
                    or con.execute("SELECT 1 FROM pool_blocks WHERE pool_id=?", (i.pool_id,)).fetchone() is not None):
                return result
            clock = con.execute("SELECT * FROM clock").fetchone()
            security = con.execute("SELECT * FROM security").fetchone()
            if clock is None or security is None or not clock["trusted"] or security["locked"] or security["epoch"] != i.security_epoch:
                return result
            now = clock["utc_ns"]
            windows = {r["window_id"]: r for r in _rows(con, "windows", "window_id") if r["pool_id"] == i.pool_id}
            active = {key for key, w in windows.items() if w["start_utc_ns"] <= now < w["end_utc_ns"]}
            if active != {b.window_id for b in i.bounds}:
                return result
            observations = []
            for row in con.execute("SELECT document FROM quota_observations"):
                obs = _decode_quota(row[0], OfflineQuotaObservation, _quota_observation)
                if obs.pool_id == i.pool_id:
                    observations.append(obs)
            if not _quota_periods_consistent(observations):
                return result
            by_window = {o.window_id: o for o in observations}
            active_obs = [o for o in observations if o.start_utc_ns <= now < o.end_utc_ns]
            if ({o.window_id for o in active_obs} != active or len(active_obs) != len(policy.required_limits)
                    or {o.limit_id for o in active_obs} != set(policy.required_limits)
                    or not {"daily", "weekly"} <= {o.kind for o in active_obs}):
                return result
            for obs in active_obs:
                window = windows[obs.window_id]
                if (not _quota_window_matches(obs, window, policy) or _quota_freshness(obs, clock) != "fresh"
                        or window["manager_reserve"] != (window["cap"] + 3) // 4):
                    return result
                if obs.kind == "daily" and not _quota_daily_matches(obs, by_window, windows, policy, clock):
                    return result
            accounting = _accounting(_rows(con, "windows", "window_id"), _rows(con, "reservations", "reservation_id"),
                                     _rows(con, "settlements", "ordinal"))
            warnings = []
            window_evidence = []
            worker = i.role not in MANAGERS
            for bound in i.bounds:
                window = windows[bound.window_id]
                totals = accounting[bound.window_id]
                cap = window["cap"]
                worker_cap = cap - window["manager_reserve"]
                # The claim's verified original reservation is already included
                # in all held amounts. Never double count or subtract it.
                if own_hold is not None:
                    _require(totals["reserved_total"] >= own_hold[bound.window_id]
                             and (not worker or totals["reserved_worker"] >= own_hold[bound.window_id]))
                addition = bound.amount if own_hold is None else 0
                projected = totals["spent"] + totals["reserved_total"] + addition
                projected_worker = totals["worker_spent"] + totals["reserved_worker"] + addition
                if projected > cap or (worker and projected_worker > worker_cap):
                    return result
                if ((cap > 0 and 5 * projected >= 4 * cap)
                        or (worker and worker_cap > 0 and 5 * projected_worker >= 4 * worker_cap)):
                    warnings.append(bound.window_id)
                obs = by_window[bound.window_id]
                window_evidence.append({"window_id": bound.window_id, "observation_id": obs.observation_id,
                                        "observation_digest": _digest(_json(asdict(obs))),
                                        "start_utc_ns": window["start_utc_ns"], "end_utc_ns": window["end_utc_ns"],
                                        "cap": cap, "manager_reserve": window["manager_reserve"],
                                        "spent": totals["spent"], "worker_spent": totals["worker_spent"],
                                        "reserved_total": totals["reserved_total"], "reserved_worker": totals["reserved_worker"],
                                        "bound": bound.amount, "warning": bound.window_id in warnings})
                if own_hold is not None:
                    window_evidence[-1]["own_held_amount"] = own_hold[bound.window_id]
            if evidence is not None:
                evidence["windows"] = sorted(window_evidence, key=lambda w: w["window_id"])
            return {**result, "status": "eligible", "warning_window_ids": sorted(warnings)}

    def evaluate_offline_consent(self, request: OfflineConsentRequest) -> dict:
        _consent_request(request)
        with self._transaction(write=False) as con:
            return self._evaluate_consent(con, request)

    @staticmethod
    def _evaluate_consent(con, request, evidence=None):
            result = {"status": "denied", "request_id": request.request_id, "dispatch_allowed": False}
            p = con.execute("SELECT document,digest FROM principals WHERE principal_id=?", (request.principal_id,)).fetchone()
            c = con.execute("SELECT document,digest FROM capabilities WHERE capability_id=?", (request.capability_id,)).fetchone()
            if evidence is not None:
                evidence["principal_digest"] = p["digest"] if p else None
                evidence["capability_digest"] = c["digest"] if c else None
            if p is None or c is None:
                return result
            principal = _decode_consent(p[0], OfflinePrincipal, _principal)
            cap = _decode_consent(c[0], OfflineCapability, _capability)
            d = con.execute("SELECT * FROM decisions WHERE decision_id=?", (cap.decision_id,)).fetchone()
            if d is None:
                return result
            if evidence is not None:
                evidence["decision_digest"] = d["digest"]
                evidence["current_generation"] = d["current_generation"]
            decision = _decode_consent(d["document"], OfflineConsentDecision, _decision)
            clock = con.execute("SELECT * FROM clock").fetchone()
            security = con.execute("SELECT * FROM security").fetchone()
            i = request.intent
            fields = ("project_id", "task_id", "attempt_id", "run_id", "worker_id", "actor_id", "role")
            if (clock is not None and security is not None and clock["trusted"] and not security["locked"]
                    and principal.role != "assistant"
                    and all(getattr(principal, field) == getattr(i, field) for field in fields)
                    and principal.provider_id == request.provider_id and principal.model_id == request.model_id
                    and principal.principal_id == request.principal_id == cap.principal_id == decision.principal_id
                    and cap.decision_id == decision.decision_id and cap.capability_id == request.capability_id
                    and decision.intent == cap.intent == i and decision.effect == cap.effect == request.effect
                    and decision.decision == "Allowed" and set(decision.allowed_layers) == CONSENT_LAYERS
                    and not d["revoked"] and d["current_generation"] == decision.generation == cap.generation == i.lease_generation < MAX_INT
                    and security["epoch"] == decision.security_epoch == cap.security_epoch == i.security_epoch
                    and clock["boot_id"] == decision.boot_id == cap.boot_id
                    and clock["utc_ns"] < cap.expires_utc_ns <= decision.expires_utc_ns
                    and clock["boottime_ns"] < cap.expires_boottime_ns <= decision.expires_boottime_ns
                    and cap.single_use and not cap.delegable):
                result["status"] = "eligible"
            return result

    def lock_offline_security(self, incident: OfflineSecurityIncident) -> dict:
        _incident(incident)
        doc = _json(asdict(incident))
        digest = _digest(doc)
        iid = incident.incident_id
        with self._transaction() as con:
            fixture = con.execute("SELECT document,digest FROM security_incident_fixtures WHERE incident_id=?", (iid,)).fetchone()
            if fixture is None or tuple(fixture) != (doc, digest):
                return _incident_result(iid)
            prior = con.execute("SELECT response FROM security_incidents WHERE incident_id=?", (iid,)).fetchone()
            if prior is not None:
                return {**json.loads(prior[0]), "status": "duplicate"}
            security = con.execute("SELECT * FROM security").fetchone()
            if security is None or security["epoch"] != incident.expected_epoch:
                return _incident_result(iid)
            anchor = con.execute("SELECT * FROM security_history").fetchone()
            clock = _watch_clock(con.execute("SELECT * FROM clock").fetchone())
            with _mutation(con):
                prior_epoch = security["epoch"]
                epoch = min(prior_epoch + 1, MAX_INT)
                ordinal = anchor["head_seq"] + 1
                _require(ordinal <= MAX_ROWS)
                for table in ("security_incidents", "security_audit", "security_outbox"):
                    _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)
                manifest = None
                if ordinal == 1:
                    tables = {table for _, table, _, _ in MANIFEST_PROJECTIONS} | {"operations"}
                    manifest = _json(_security_manifest({table: _rows(con, table, "rowid") for table in tables}))
                before = _rows(con, "watch_runs", "run_id")
                prior_stops = _rows(con, "watch_stops", "run_id")
                plans, stop_ids, run_ids = [], [], []
                for raw in before:
                    marker = _watch_marker(raw)
                    rid = marker["run_id"]
                    run_ids.append(rid)
                    if marker["fenced"]:
                        stop_ids.append(marker["stop_id"])
                        continue
                    run = _decode_watch(con.execute("SELECT document FROM watch_run_fixtures WHERE run_id=?", (rid,)).fetchone()[0], OfflineWatchRun, _watch_run)
                    config, _, link = self._watch_context(con, run)
                    _require(link is not None)
                    plan = self._watch_plan_stop(con, run, config, marker, link, clock, security_incident_id=iid)
                    _require(plan is not None and len(plan["event"].encode()) <= 8192)
                    plans.append(plan)
                    stop_ids.append(plan["stop_id"])
                untracked = _untracked_claims(con)
                row = {"incident_id": iid, "ordinal": ordinal, "prev_incident_id": anchor["head_incident_id"], "document": doc,
                       "digest": digest, "previous_epoch": prior_epoch, "security_epoch": epoch, "trigger_clock": _json(clock),
                       "manifest_document": manifest, "manifest_digest": _digest(manifest) if manifest is not None else None,
                       "response": None, "event": None, "audit_id": uuid4().hex, "outbox_id": uuid4().hex}
                result = _incident_result(iid, "locked", previous_epoch=prior_epoch, security_epoch=epoch, locked=True,
                                          stop_ids=stop_ids, untracked_claim_ids=untracked, audit_id=row["audit_id"], outbox_id=row["outbox_id"])
                row["response"] = _json(result)
                row["event"] = _json(_incident_event(row, run_ids, stop_ids, untracked))
                self._watch_preflight(con, plans)
                planned = sum(3 * len(p["event"].encode()) + len(_json(p).encode()) for p in plans)
                planned += 2 * len(row["event"].encode()) + len(_json(row).encode()) + len(doc.encode()) + 4096
                _require(con.execute("PRAGMA page_count").fetchone()[0] * con.execute("PRAGMA page_size").fetchone()[0] + planned <= MAX_STATE)
                _require(con.execute("INSERT INTO security_audit VALUES (?,?,?)", (row["audit_id"], iid, row["event"])).rowcount == 1)
                _require(con.execute("INSERT INTO security_outbox VALUES (?,?,?,'pending')", (row["outbox_id"], iid, row["event"])).rowcount == 1)
                _require(con.execute("INSERT INTO security_incidents VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tuple(row.values())).rowcount == 1)
                _require(con.execute("UPDATE security SET epoch=?,locked=1 WHERE singleton=1 AND epoch=?", (epoch, prior_epoch)).rowcount == 1)
                _require(con.execute("UPDATE security_history SET head_seq=?,head_incident_id=? WHERE singleton=1 AND head_seq=?", (ordinal, iid, ordinal - 1)).rowcount == 1)
                for plan in plans:
                    self._watch_apply_stop(con, plan)
                after = _rows(con, "watch_runs", "run_id")
                stops = {r["run_id"]: r for r in _rows(con, "watch_stops", "run_id")}
                _require([r["run_id"] for r in after] == run_ids and set(stops) == set(run_ids)
                         and all(r["fenced"] == 1 and r["stop_id"] == stops[r["run_id"]]["stop_id"] for r in after)
                         and [r["stop_id"] for r in after] == stop_ids and _untracked_claims(con) == untracked)
                _require(all(stops[r["run_id"]] == r for r in prior_stops))
                return result

    def revoke_offline(self, revocation: OfflineRevocation) -> dict:
        _revocation(revocation)
        doc = _json(asdict(revocation))
        digest = _digest(doc)
        with self._transaction() as con:
            old = con.execute("SELECT * FROM revocations WHERE command_id=? OR decision_id=?",
                              (revocation.command_id, revocation.decision_id)).fetchall()
            if old:
                if len(old) == 1 and old[0]["document"] == doc:
                    return _revocation_response(old[0], "duplicate")
                raise LedgerConflict("offline ledger conflict")
            fixture = con.execute("SELECT * FROM revocation_fixtures WHERE command_id=?", (revocation.command_id,)).fetchone()
            _require(fixture is not None and (fixture["document"], fixture["digest"]) == (doc, digest))
            state = con.execute("SELECT * FROM decisions WHERE decision_id=?", (revocation.decision_id,)).fetchone()
            _require(state is not None and not state["revoked"] and state["current_generation"] == revocation.expected_generation)
            decision = _decode_consent(state["document"], OfflineConsentDecision, _decision)
            _require(decision.grantor_id == revocation.grantor_id)
            clock = con.execute("SELECT * FROM clock").fetchone()
            _require(clock is not None)
            # Saturating terminal generation: even MAX_INT can be narrowed,
            # never wrapped or made eligible. This is not execution fencing.
            row = {"command_id": revocation.command_id, "decision_id": revocation.decision_id,
                   "document": doc, "digest": digest, "generation": min(revocation.expected_generation + 1, MAX_INT),
                   "boot_id": clock["boot_id"], "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"],
                   "trusted": clock["trusted"], "audit_id": uuid4().hex, "outbox_id": uuid4().hex}
            event = _json(_revocation_event(revocation, decision, row))
            before = _rows(con, "watch_runs", "run_id")
            prior_stops = _rows(con, "watch_stops", "run_id")
            targets = []
            for raw in before:
                run = _decode_watch(con.execute("SELECT document FROM watch_run_fixtures WHERE run_id=?", (raw["run_id"],)).fetchone()[0], OfflineWatchRun, _watch_run)
                config, _, link = self._watch_context(con, run)
                _require(link is not None)
                cap = _decode_consent(con.execute("SELECT document FROM capabilities WHERE capability_id=?",
                                      (link["request"].consent_request.capability_id,)).fetchone()[0], OfflineCapability, _capability)
                if cap.decision_id == revocation.decision_id and not raw["fenced"]:
                    targets.append((run, config, _watch_marker(raw), link))
            with _mutation(con):
                for table in ("revocations", "consent_audit", "consent_outbox"):
                    _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)
                _require(con.execute("INSERT INTO consent_audit VALUES (?,?,?)", (row["audit_id"], revocation.decision_id, event)).rowcount == 1)
                _require(con.execute("INSERT INTO consent_outbox VALUES (?,?,?)", (row["outbox_id"], revocation.decision_id, event)).rowcount == 1)
                _require(con.execute("INSERT INTO revocations VALUES (?,?,?,?,?,?,?,?,?,?,?)", tuple(row.values())).rowcount == 1)
                _require(con.execute("UPDATE decisions SET current_generation=?,revoked=1,revocation_id=? WHERE decision_id=? AND revoked=0",
                                     (row["generation"], revocation.command_id, revocation.decision_id)).rowcount == 1)
                plans = [self._watch_plan_stop(con, run, config, marker, link, _watch_clock(row))
                         for run, config, marker, link in targets]
                _require(all(plan is not None for plan in plans))
                self._watch_preflight(con, plans)
                for plan in plans:
                    self._watch_apply_stop(con, plan)
                # Re-derive coverage independently of the selected targets,
                # from every registered fixture's exact broker capability.
                after = {r["run_id"]: r for r in _rows(con, "watch_runs", "run_id")}
                stops = {r["run_id"]: r for r in _rows(con, "watch_stops", "run_id")}
                _require(set(after) == {r["run_id"] for r in before})
                existing = {r["run_id"]: r for r in prior_stops}
                expected = set(existing)
                for raw in before:
                    rid = raw["run_id"]
                    run = _decode_watch(con.execute("SELECT document FROM watch_run_fixtures WHERE run_id=?", (rid,)).fetchone()[0], OfflineWatchRun, _watch_run)
                    request = _decode_broker(con.execute("SELECT document FROM broker_requests WHERE broker_request_id=?", (run.broker_request_id,)).fetchone()[0])
                    cap = _decode_consent(con.execute("SELECT document FROM capabilities WHERE capability_id=?",
                                          (request.consent_request.capability_id,)).fetchone()[0], OfflineCapability, _capability)
                    if cap.decision_id == revocation.decision_id:
                        expected.add(rid)
                        _require(after[rid]["fenced"] == 1 and rid in stops and after[rid]["stop_id"] == stops[rid]["stop_id"])
                    if raw["fenced"] or cap.decision_id != revocation.decision_id:
                        _require(after[rid] == raw and stops.get(rid) == existing.get(rid))
                _require(set(stops) == expected)
                return _revocation_response(row, "revoked")

    def _observe_offline_clock(self, sample: ClockSample) -> None:
        _clock(sample)
        with self._transaction() as con:
            row = con.execute("SELECT * FROM clock").fetchone()
            _require(row is not None)
            if not row["trusted"]:
                return
            if sample.boot_id != row["boot_id"] or sample.utc_ns < row["utc_ns"] or sample.boottime_ns < row["boottime_ns"]:
                con.execute("UPDATE clock SET trusted=0 WHERE singleton=1")
            else:
                con.execute("UPDATE clock SET utc_ns=?,boottime_ns=? WHERE singleton=1", (sample.utc_ns, sample.boottime_ns))

    @staticmethod
    def _receipt(con, intent, status):
        reservations = [r[0] for r in con.execute("SELECT reservation_id FROM reservations WHERE operation_id=? ORDER BY reservation_id", (intent.operation_id,))]
        outbox = [r["outbox_id"] for r in con.execute("SELECT outbox_id,event FROM outbox WHERE operation_id=? ORDER BY outbox_id", (intent.operation_id,))
                  if json.loads(r["event"])["event_type"] == "dispatch.prepared"]
        return {"status": status, "operation_id": intent.operation_id, "project_id": intent.project_id,
                "task_id": intent.task_id, "attempt_id": intent.attempt_id, "run_id": intent.run_id,
                "reservation_ids": reservations, "outbox_ids": outbox, "dispatch_allowed": False}

    def prepare(self, intent: DispatchIntent, admission_id: str) -> dict:
        _intent(intent)
        _id(admission_id)
        document = _document(intent)
        digest = hashlib.sha256(document.encode()).hexdigest()
        with self._transaction() as con:
            _require(not _broker_overlap(_broker_scope_from_db(con), intent, admission_id))
            scope = (intent.project_id, intent.task_id)
            prior = con.execute("SELECT * FROM operations WHERE operation_id=? OR (project_id=? AND task_id=? AND idempotency_key=?)",
                                (intent.operation_id, *scope, intent.idempotency_key)).fetchall()
            if prior:
                if len(prior) == 1 and prior[0]["intent"] == document and prior[0]["admission_id"] == admission_id:
                    return self._receipt(con, intent, "duplicate")
                raise LedgerConflict("offline ledger conflict")
            a = con.execute("SELECT * FROM admissions WHERE admission_id=?", (admission_id,)).fetchone()
            _require(a is not None)
            if a["used"]:
                raise LedgerConflict("offline ledger conflict")
            _require(a["intent"] == document)
            _require(con.execute("SELECT 1 FROM pool_blocks WHERE pool_id=?", (intent.pool_id,)).fetchone() is None)
            clock = con.execute("SELECT * FROM clock").fetchone()
            security = con.execute("SELECT * FROM security").fetchone()
            _require(clock is not None and security is not None and clock["trusted"] and not security["locked"])
            _require(not a["revoked"] and a["current_generation"] == intent.lease_generation and security["epoch"] == intent.security_epoch)
            now = clock["utc_ns"]
            _require(a["boot_id"] == clock["boot_id"] and now < a["expires_utc_ns"] and clock["boottime_ns"] < a["expires_boottime_ns"])
            if con.execute("SELECT 1 FROM tasks WHERE project_id=? AND task_id=?", scope).fetchone() or con.execute("SELECT 1 FROM runs WHERE run_id=?", (intent.run_id,)).fetchone():
                raise LedgerConflict("offline ledger conflict")
            active = {r["window_id"]: r for r in con.execute("SELECT * FROM windows WHERE pool_id=? AND start_utc_ns<=? AND end_utc_ns>?", (intent.pool_id, now, now))}
            _require(set(active) == {b.window_id for b in intent.bounds})
            worker = intent.role not in MANAGERS
            accounting = _accounting(_rows(con, "windows", "window_id"), _rows(con, "reservations", "reservation_id"),
                                     _rows(con, "settlements", "ordinal"))
            for bound in intent.bounds:
                w = active[bound.window_id]
                totals = accounting[bound.window_id]
                _require(totals["spent"] + totals["reserved_total"] + bound.amount <= w["cap"])
                if worker:
                    _require(totals["worker_spent"] + totals["reserved_worker"] + bound.amount <= w["cap"] - w["manager_reserve"])
            _require(con.execute("SELECT COUNT(*) FROM operations").fetchone()[0] < MAX_ROWS)
            _event_capacity(con)
            # All policy, quota and conflict checks precede this boundary.
            # Any failure during persistence is a storage failure, not a
            # policy denial. The enclosing transaction rolls back every row.
            try:
                response = self._persist_prepared(con, intent, admission_id, document, digest, clock, worker)
                _security_reserve(con)
                _validate_state(con)
                return response
            except Exception:
                raise LedgerStorageError("offline ledger storage failed") from None

    def _persist_prepared(self, con, intent, admission_id, document, digest, clock, worker):
        scope = (intent.project_id, intent.task_id)
        con.execute("UPDATE admissions SET used=1 WHERE admission_id=?", (admission_id,))
        con.execute("INSERT INTO tasks VALUES (?,?,?,?,?)", (*scope, "prepared", intent.requirement_revision, intent.acceptance_revision))
        con.execute("INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?)", (*scope, intent.attempt_id,
                    f"agents/{intent.task_id}/{intent.attempt_id}", "prepared", intent.base_commit, intent.candidate_commit, intent.test_digest))
        con.execute("INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?)", (intent.run_id, *scope, intent.attempt_id,
                    intent.worker_id, intent.actor_id, intent.role, "prepared", intent.lease_generation, intent.security_epoch))
        con.execute("INSERT INTO operations VALUES (?,?,?,?,?,?,?,?,?,NULL,NULL)", (intent.operation_id, *scope,
                    intent.idempotency_key, admission_id, intent.run_id, document, digest, "prepared"))
        for bound in intent.bounds:
            con.execute("INSERT INTO reservations VALUES (?,?,?,?,?)", (uuid4().hex, intent.operation_id, bound.window_id, bound.amount, worker))
        eid = uuid4().hex
        event = _event(intent, admission_id, clock, eid)
        con.execute("INSERT INTO audit VALUES (?,?,?)", (eid, intent.operation_id, _json(event)))
        con.execute("INSERT INTO outbox (outbox_id,operation_id,event) VALUES (?,?,?)", (uuid4().hex, intent.operation_id, _json(event)))
        return self._receipt(con, intent, "prepared")

    def prepare_broker_offline(self, request: OfflineBrokerRequest) -> dict:
        _broker_request(request)
        doc = _json(asdict(request))
        digest = _digest(doc)
        rid = request.broker_request_id
        result = _broker_result(request)
        with self._transaction() as con:
            seed = con.execute("SELECT * FROM broker_requests WHERE broker_request_id=?", (rid,)).fetchone()
            prior = con.execute("SELECT * FROM broker_decisions WHERE broker_request_id=?", (rid,)).fetchone()
            if prior is not None:
                if seed["document"] != doc or prior["request_digest"] != digest:
                    raise LedgerConflict("offline ledger conflict")
                return {**json.loads(prior["response"]), "status": "duplicate"}
            if seed is None or (seed["document"], seed["digest"]) != (doc, digest):
                return result
            for i in _broker_intents(request):
                if (con.execute("SELECT 1 FROM operations WHERE operation_id=? OR run_id=? OR (project_id=? AND task_id=?)",
                                (i.operation_id, i.run_id, i.project_id, i.task_id)).fetchone()
                        or con.execute("SELECT 1 FROM tasks WHERE project_id=? AND task_id=?", (i.project_id, i.task_id)).fetchone()
                        or con.execute("SELECT 1 FROM runs WHERE run_id=?", (i.run_id,)).fetchone()):
                    raise LedgerConflict("offline ledger conflict")
            if (con.execute("SELECT 1 FROM broker_capability_uses WHERE capability_id=?", (request.consent_request.capability_id,)).fetchone()
                    or con.execute("SELECT 1 FROM admissions WHERE admission_id=?", (seed["admission_id"],)).fetchone()):
                raise LedgerConflict("offline ledger conflict")
            evidence = _broker_evidence(con)
            if not _broker_identity(request):
                reason = "identity-mismatch"
            elif self._evaluate_consent(con, request.consent_request, evidence)["status"] != "eligible":
                reason = "consent-denied"
            else:
                quota = self._evaluate_quota(con, request.quota_request, evidence)
                reason = None if quota["status"] == "eligible" else "quota-denied"
            i = request.consent_request.intent
            for table in ("broker_decisions", "broker_audit", "broker_outbox"):
                _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)
            if reason is None:
                for table in ("admissions", "operations", "tasks", "attempts", "runs", "broker_capability_uses"):
                    _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)
                bound_count = sum(len(_decode_intent(r[0]).bounds) for r in con.execute("SELECT intent FROM admissions"))
                _require(bound_count + len(i.bounds) <= MAX_ROWS)
                _require(con.execute("SELECT count(*) FROM reservations").fetchone()[0] + len(i.bounds) <= MAX_ROWS)
                _event_capacity(con)
            # Deterministic conservative data budget before the mutation. SQLite
            # still enforces its actual page cap; unexpected I/O is StorageError.
            page_bytes = con.execute("PRAGMA page_count").fetchone()[0] * con.execute("PRAGMA page_size").fetchone()[0]
            maximum_response = {**result, "reservation_ids": ["x" * 32] * len(i.bounds),
                                "warning_window_ids": [b.window_id for b in i.bounds]}
            planned = 4 * len(_json([maximum_response, evidence]).encode())
            if reason is None:
                planned += 5 * len(_document(i).encode()) + 256 * len(i.bounds)
            _require(page_bytes + planned <= MAX_STATE)
            result.update(broker_audit_id=uuid4().hex, broker_outbox_id=uuid4().hex, reason=reason)
            with _mutation(con, growth=True):
                if reason is None:
                    cap_row = con.execute("SELECT document FROM capabilities WHERE capability_id=?", (request.consent_request.capability_id,)).fetchone()
                    cap = _decode_consent(cap_row[0], OfflineCapability, _capability)
                    d = _decode_consent(con.execute("SELECT document FROM decisions WHERE decision_id=?", (cap.decision_id,)).fetchone()[0], OfflineConsentDecision, _decision)
                    aid = seed["admission_id"]
                    clock = evidence["clock"]
                    intent_doc = _document(i)
                    _require(con.execute("INSERT INTO admissions VALUES (?,?,?,?,?,?,0,0)", (aid, intent_doc, cap.boot_id,
                                min(cap.expires_utc_ns, d.expires_utc_ns), min(cap.expires_boottime_ns, d.expires_boottime_ns), cap.generation)).rowcount == 1)
                    prepared = self._persist_prepared(con, i, aid, intent_doc, _digest(intent_doc), clock, i.role not in MANAGERS)
                    audit = con.execute("SELECT event_id FROM audit WHERE operation_id=?", (i.operation_id,)).fetchone()[0]
                    result.update(status="prepared", outcome="prepared", admission_id=aid, audit_id=audit,
                                  reservation_ids=prepared["reservation_ids"], outbox_ids=prepared["outbox_ids"],
                                  warning_window_ids=quota["warning_window_ids"])
                event = _json(_broker_event(result, evidence))
                _require(con.execute("INSERT INTO broker_audit VALUES (?,?,?)", (result["broker_audit_id"], rid, event)).rowcount == 1)
                _require(con.execute("INSERT INTO broker_outbox VALUES (?,?,?,'pending')", (result["broker_outbox_id"], rid, event)).rowcount == 1)
                _require(con.execute("INSERT INTO broker_decisions VALUES (?,?,?,?,?,?,?,?)", (rid, digest, _json(result), _json(evidence),
                            i.operation_id if reason is None else None, result["admission_id"], result["broker_audit_id"], result["broker_outbox_id"])).rowcount == 1)
                if reason is None:
                    _require(con.execute("INSERT INTO broker_capability_uses VALUES (?,?,?)", (result["capability_id"], rid, i.operation_id)).rowcount == 1)
                    _require(con.execute("UPDATE operations SET broker_request_id=? WHERE operation_id=?", (rid, i.operation_id)).rowcount == 1)
                return result

    def _worker_current_consent(self, con, link, clock, session=None):
        evidence = _broker_evidence(con)
        request = link["request"]
        origin = link["claim_evidence"]
        consent = self._evaluate_consent(con, request.consent_request, evidence)
        if (consent["status"] != "eligible" or evidence["current_generation"] != origin["current_generation"]
                or evidence["security_epoch"] != origin["security_epoch"] or clock is None
                or clock["boot_id"] != origin["clock"]["boot_id"] or clock["utc_ns"] < origin["clock"]["utc_ns"]
                or clock["boottime_ns"] < origin["clock"]["boottime_ns"]):
            return False
        if session is not None:
            return (clock["boot_id"] == session["boot_id"] and clock["utc_ns"] >= session["utc_ns"]
                    and clock["boottime_ns"] >= session["boottime_ns"] and evidence["current_generation"] == session["generation"]
                    and evidence["security_epoch"] == session["security_epoch"])
        return True

    def _worker_current_quota(self, con, link):
        evidence = _broker_evidence(con)
        result = self._evaluate_quota(con, link["request"].quota_request, evidence, own_hold=link["own_hold"])
        fields = ("window_id", "observation_id", "observation_digest", "start_utc_ns", "end_utc_ns", "cap", "manager_reserve", "bound")
        return (result["status"] == "eligible" and [tuple(w[k] for k in fields) for w in evidence["windows"]]
                == [tuple(w[k] for k in fields) for w in link["claim_evidence"]["windows"]])

    @staticmethod
    def _worker_capacity(con, tables, planned):
        for table in tables:
            _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)
        page_bytes = con.execute("PRAGMA page_count").fetchone()[0] * con.execute("PRAGMA page_size").fetchone()[0]
        _require(page_bytes + planned <= MAX_STATE)

    @staticmethod
    def _worker_append_event(con, row, event):
        doc = _json(event)
        _require(con.execute("INSERT INTO worker_audit VALUES (?,?,?,?)", (row["audit_id"], row["session_id"], event["event_type"], doc)).rowcount == 1)
        _require(con.execute("INSERT INTO worker_outbox VALUES (?,?,?,?,'pending')", (row["outbox_id"], row["session_id"], event["event_type"], doc)).rowcount == 1)

    @staticmethod
    def _watch_context(con, run):
        row = con.execute("SELECT * FROM watchdog_configs WHERE config_id=?", (run.config_id,)).fetchone()
        _require(row is not None)
        config = _decode_watch(row["document"], OfflineWatchdogConfig, _watch_config)
        return config, row["digest"], _watch_link_from_db(con, run)

    def _watch_plan_stop(self, con, run, config, marker, link, clock, *, registration=False, rejected_event=None, security_incident_id=None):
        if marker["fenced"]:
            return None
        if security_incident_id is None and registration:
            security_incident_id = con.execute("SELECT head_incident_id FROM security_history").fetchone()[0]
        consent_state = None
        consent_valid = False
        if security_incident_id is None and not _watch_clock_bad(marker, config, clock):
            consent_valid = self._worker_current_consent(con, link, clock)
            cap = _decode_consent(con.execute("SELECT document FROM capabilities WHERE capability_id=?",
                                  (link["request"].consent_request.capability_id,)).fetchone()[0], OfflineCapability, _capability)
            d = con.execute("SELECT current_generation,revoked FROM decisions WHERE decision_id=?", (cap.decision_id,)).fetchone()
            s = con.execute("SELECT epoch,locked FROM security").fetchone()
            consent_state = {"locked": bool(s["locked"]), "epoch": s["epoch"], "revoked": bool(d["revoked"]),
                             "generation": d["current_generation"], "valid": consent_valid}
        reason = "security-locked" if security_incident_id is not None else _watch_due(marker, config, clock, consent_valid)
        if rejected_event is not None:
            _require(reason is None and consent_valid and not registration)
            reason = "clock-untrusted"
        if reason is None:
            return None
        audit_id, outbox_id = uuid4().hex, uuid4().hex
        event = _watch_stop_event(run, config, marker, reason, clock, audit_id)
        return {"stop_id": event["stop_id"], "run_id": run.run_id, "event": _json(event),
                "consent_state": _json(consent_state) if consent_state is not None else None,
                "rejected_event": _json(rejected_event) if rejected_event is not None else None,
                "at_registration": int(registration), "audit_id": audit_id, "outbox_id": outbox_id,
                "security_incident_id": security_incident_id}

    @staticmethod
    def _watch_preflight(con, plans, *, marker=False, receipt=False):
        counts = {"watch_stops": len(plans), "watch_audit": len(plans), "watch_outbox": len(plans),
                  "watch_runs": int(marker), "watch_events": int(receipt)}
        for table, added in counts.items():
            _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] + added <= MAX_ROWS)
        planned = sum(3 * len(p["event"].encode()) + len(_json(p).encode()) for p in plans) + 4096 * (int(marker) + int(receipt))
        page_bytes = con.execute("PRAGMA page_count").fetchone()[0] * con.execute("PRAGMA page_size").fetchone()[0]
        _require(page_bytes + planned <= MAX_STATE)

    @staticmethod
    def _watch_apply_stop(con, plan):
        event = json.loads(plan["event"])
        rid, stop_id = plan["run_id"], plan["stop_id"]
        _require(con.execute("INSERT INTO watch_audit VALUES (?,?,?)", (plan["audit_id"], rid, plan["event"])).rowcount == 1)
        _require(con.execute("INSERT INTO watch_outbox VALUES (?,?,?,'pending')", (plan["outbox_id"], rid, plan["event"])).rowcount == 1)
        _require(con.execute("INSERT INTO watch_stops VALUES (?,?,?,?,?,?,?,?,?)", tuple(plan.values())).rowcount == 1)
        _require(con.execute("UPDATE watch_runs SET current_generation=?,fenced=1,stop_id=?,logical_state=?,checkpoint_required=?,registration_stop_id=CASE WHEN ? THEN ? ELSE registration_stop_id END WHERE run_id=? AND fenced=0",
                             (event["fenced_generation"], stop_id, event["logical_state"], event["checkpoint_required"],
                              plan["at_registration"], stop_id, rid)).rowcount == 1)

    def register_offline_watch_run(self, run: OfflineWatchRun) -> dict:
        _watch_run(run)
        doc = _json(asdict(run))
        with self._transaction() as con:
            fixture = con.execute("SELECT * FROM watch_run_fixtures WHERE run_id=?", (run.run_id,)).fetchone()
            if fixture is None or (fixture["document"], fixture["digest"]) != (doc, _digest(doc)):
                return _watch_registration_result(run.run_id)
            prior = con.execute("SELECT * FROM watch_runs WHERE run_id=?", (run.run_id,)).fetchone()
            if prior is not None:
                return _watch_registration_result(run.run_id, "duplicate", json.loads(prior["registered_clock"]), prior["registration_stop_id"])
            config, config_digest, link = self._watch_context(con, run)
            if link is None:
                return _watch_registration_result(run.run_id)
            clock = _watch_clock(con.execute("SELECT * FROM clock").fetchone())
            origin = link["claim_evidence"]["clock"]
            i = link["request"].consent_request.intent
            marker = {"run_id": run.run_id, "config_digest": config_digest, "original_claim_clock": origin,
                      "registered_clock": clock, "registration_stop_id": None, "last_contact_clock": origin, "pause_clock": None,
                      "lease_generation": i.lease_generation, "current_generation": i.lease_generation, "security_epoch": i.security_epoch,
                      "fenced": 0, "stop_id": None, "logical_state": "tracking", "checkpoint_required": 0, "checkpoint_ref": None}
            plan = self._watch_plan_stop(con, run, config, marker, link, clock, registration=True)
            self._watch_preflight(con, [plan] if plan else [], marker=True)
            with _mutation(con, growth=plan is None):
                stored = {**marker, "original_claim_clock": _json(origin), "registered_clock": _json(clock), "last_contact_clock": _json(origin)}
                _require(con.execute("INSERT INTO watch_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tuple(stored.values())).rowcount == 1)
                if plan is not None:
                    self._watch_apply_stop(con, plan)
                return _watch_registration_result(run.run_id, "registered", clock, plan["stop_id"] if plan else None)

    def record_offline_watch_event(self, event: OfflineWatchEvent) -> dict:
        _watch_event(event)
        doc = _json(asdict(event))
        with self._transaction() as con:
            fixture = con.execute("SELECT * FROM watch_event_fixtures WHERE event_id=?", (event.event_id,)).fetchone()
            raw = con.execute("SELECT * FROM watch_runs WHERE run_id=?", (event.run_id,)).fetchone()
            if fixture is None or (fixture["document"], fixture["digest"]) != (doc, _digest(doc)) or raw is None:
                return _watch_event_result(event)
            marker = _watch_marker(raw)
            run = _decode_watch(con.execute("SELECT document FROM watch_run_fixtures WHERE run_id=?", (event.run_id,)).fetchone()[0], OfflineWatchRun, _watch_run)
            if (event.ownership_token, event.lease_generation, event.security_epoch) != (run.ownership_token, marker["lease_generation"], marker["security_epoch"]):
                return _watch_event_result(event)
            prior = con.execute("SELECT * FROM watch_events WHERE event_id=?", (event.event_id,)).fetchone()
            if prior is not None:
                return _watch_event_result(event, "duplicate", json.loads(prior["observed_clock"]))
            if marker["fenced"]:
                return _watch_event_result(event, stop_id=marker["stop_id"])
            config, _, link = self._watch_context(con, run)
            _require(link is not None)
            clock = _watch_clock(con.execute("SELECT * FROM clock").fetchone())
            plan = self._watch_plan_stop(con, run, config, marker, link, clock)
            if plan is not None:
                self._watch_preflight(con, [plan])
                with _mutation(con):
                    self._watch_apply_stop(con, plan)
                    return _watch_event_result(event, stop_id=plan["stop_id"])
            if (event.lease_generation != marker["current_generation"] or event.security_epoch != marker["security_epoch"]
                    or (event.kind == "pause" and marker["pause_clock"] is not None)):
                return _watch_event_result(event)
            duration = {"heartbeat": config.disconnect_ns, "pause": config.pause_ns}.get(event.kind)
            if duration is not None and _watch_deadline(clock, duration) is None:
                plan = self._watch_plan_stop(con, run, config, marker, link, clock,
                                             rejected_event={"event_id": event.event_id, "digest": fixture["digest"], "kind": event.kind})
                self._watch_preflight(con, [plan])
                with _mutation(con):
                    self._watch_apply_stop(con, plan)
                    return _watch_event_result(event, stop_id=plan["stop_id"])
            ordinal = con.execute("SELECT count(*) FROM watch_events WHERE run_id=?", (event.run_id,)).fetchone()[0] + 1
            self._watch_preflight(con, [], receipt=True)
            with _mutation(con, growth=True):
                _require(con.execute("INSERT INTO watch_events VALUES (?,?,?,?,?,?)", (event.event_id, event.run_id, ordinal, doc, _digest(doc), _json(clock))).rowcount == 1)
                if event.kind == "heartbeat":
                    _require(con.execute("UPDATE watch_runs SET last_contact_clock=? WHERE run_id=? AND fenced=0", (_json(clock), event.run_id)).rowcount == 1)
                elif event.kind == "pause":
                    _require(con.execute("UPDATE watch_runs SET pause_clock=?,logical_state='paused' WHERE run_id=? AND fenced=0 AND pause_clock IS NULL", (_json(clock), event.run_id)).rowcount == 1)
                return _watch_event_result(event, "recorded", clock)

    def tick_offline_watchdog(self) -> dict:
        with self._transaction() as con:
            plans = []
            clock_row = con.execute("SELECT * FROM clock").fetchone()
            for raw in con.execute("SELECT * FROM watch_runs ORDER BY run_id"):
                marker = _watch_marker(raw)
                if marker["fenced"]:
                    continue
                run = _decode_watch(con.execute("SELECT document FROM watch_run_fixtures WHERE run_id=?", (marker["run_id"],)).fetchone()[0], OfflineWatchRun, _watch_run)
                config, _, link = self._watch_context(con, run)
                _require(link is not None and clock_row is not None)
                plan = self._watch_plan_stop(con, run, config, marker, link, _watch_clock(clock_row))
                if plan:
                    plans.append(plan)
            if plans:
                self._watch_preflight(con, plans)
                with _mutation(con):
                    for plan in plans:
                        self._watch_apply_stop(con, plan)
            return {"status": "evaluated", "stop_ids": [r[0] for r in con.execute("SELECT stop_id FROM watch_stops ORDER BY run_id")],
                    "actual_runtime_verified": False, "dispatch_allowed": False}

    def _watch_admit_worker(self, con, operation_id):
        fixture = con.execute("SELECT document FROM watch_run_fixtures WHERE operation_id=?", (operation_id,)).fetchone()
        if fixture is None:
            return True
        run = _decode_watch(fixture[0], OfflineWatchRun, _watch_run)
        row = con.execute("SELECT * FROM watch_runs WHERE run_id=?", (run.run_id,)).fetchone()
        if row is None or row["fenced"]:
            return False
        marker = _watch_marker(row)
        config, _, link = self._watch_context(con, run)
        _require(link is not None)
        clock = _watch_clock(con.execute("SELECT * FROM clock").fetchone())
        plan = self._watch_plan_stop(con, run, config, marker, link, clock)
        if plan is not None:
            self._watch_preflight(con, [plan])
            with _mutation(con):
                self._watch_apply_stop(con, plan)
            return False
        return True

    def open_offline_worker(self, binding: OfflineWorkerBinding) -> dict:
        _worker_binding(binding)
        doc = _json(asdict(binding))
        digest = _digest(doc)
        session_id = _worker_session_id(doc)
        with self._transaction() as con:
            fixture = con.execute("SELECT * FROM worker_bindings WHERE binding_id=?", (binding.binding_id,)).fetchone()
            if fixture is None or (fixture["document"], fixture["digest"]) != (doc, digest):
                return _worker_open_result(binding.binding_id)
            prior = con.execute("SELECT * FROM worker_sessions WHERE binding_id=? OR operation_id=? OR session_id=?",
                                (binding.binding_id, binding.operation_id, session_id)).fetchall()
            if prior:
                if len(prior) == 1 and (prior[0]["binding_id"], prior[0]["session_id"], prior[0]["binding_digest"]) == (binding.binding_id, session_id, digest):
                    return _worker_open_result(binding.binding_id, prior[0], "duplicate")
                raise LedgerConflict("offline ledger conflict")
            if not self._watch_admit_worker(con, binding.operation_id):
                return _worker_open_result(binding.binding_id)
            spec_row = con.execute("SELECT * FROM worker_specs WHERE spec_id=?", (binding.spec_id,)).fetchone()
            if spec_row is None:
                return _worker_open_result(binding.binding_id)
            spec = _decode_worker(spec_row["document"], OfflineWorkerSpec, _worker_spec)
            link = _worker_link_from_db(con, binding, spec)
            clock = con.execute("SELECT * FROM clock").fetchone()
            if link is None or not self._worker_current_consent(con, link, clock) or not self._worker_current_quota(con, link):
                return _worker_open_result(binding.binding_id)
            i = link["request"].consent_request.intent
            row = {"session_id": session_id, "binding_id": binding.binding_id, "operation_id": binding.operation_id,
                   "spec_id": binding.spec_id, "broker_request_id": binding.broker_request_id, "claim_id": binding.claim_id,
                   "ownership_token": binding.ownership_token, "binding_digest": digest, "spec_digest": spec_row["digest"],
                   "boot_id": clock["boot_id"], "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"],
                   "generation": i.lease_generation, "security_epoch": i.security_epoch,
                   "audit_id": uuid4().hex, "outbox_id": uuid4().hex, "closed": 0}
            event = _worker_bound_event(row)
            self._worker_capacity(con, ("worker_sessions", "worker_audit", "worker_outbox"),
                                  3 * len(_json([row, event]).encode()))
            with _mutation(con, growth=True):
                self._worker_append_event(con, row, event)
                _require(con.execute("INSERT INTO worker_sessions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tuple(row.values())).rowcount == 1)
                return _worker_open_result(binding.binding_id, row, "bound")

    def exchange_offline_broker_frame(self, session_id: str, frame: bytes) -> dict:
        _id(session_id)
        _require(type(frame) is bytes)
        response_text = None
        with self._transaction() as con:
            session = con.execute("SELECT * FROM worker_sessions WHERE session_id=?", (session_id,)).fetchone()
            if session is None:
                return _frame_result(session_id)
            binding = _decode_worker(con.execute("SELECT document FROM worker_bindings WHERE binding_id=?", (session["binding_id"],)).fetchone()[0], OfflineWorkerBinding, _worker_binding)
            spec = _decode_worker(con.execute("SELECT document FROM worker_specs WHERE spec_id=?", (session["spec_id"],)).fetchone()[0], OfflineWorkerSpec, _worker_spec)
            if session["closed"]:
                size = len(frame)
                oversize = size > min(spec.max_frame_bytes, spec.max_input_bytes)
                digest = None if oversize else hashlib.sha256(frame).hexdigest()
                prior = con.execute("SELECT * FROM broker_frame_decisions WHERE session_id=?", (session_id,)).fetchone()
                if digest is not None and prior["frame_digest"] == digest and prior["frame_size"] == size:
                    return _frame_result(session_id, prior, status="duplicate")
                raise LedgerConflict("offline ledger conflict")
            if not self._watch_admit_worker(con, session["operation_id"]):
                return _frame_result(session_id)
            size = len(frame)
            oversize = size > min(spec.max_frame_bytes, spec.max_input_bytes)
            digest = None if oversize else hashlib.sha256(frame).hexdigest()
            clock = con.execute("SELECT * FROM clock").fetchone()
            request_id = None
            response_digest = response_size = None
            if oversize:
                reason = "limit-exceeded"
            else:
                link = _worker_link_from_db(con, binding, spec)
                if link is None:
                    reason = "identity-denied"
                elif not self._worker_current_consent(con, link, clock, session):
                    reason = "consent-denied"
                elif not _worker_elapsed(spec, session, clock):
                    reason = "limit-exceeded"
                elif not self._worker_current_quota(con, link):
                    reason = "quota-denied"
                else:
                    try:
                        message = _decode_frame(frame)
                    except (LedgerRejected, ValueError, TypeError, KeyError, RecursionError):
                        reason = "invalid-frame"
                    else:
                        request_id = message.request_id
                        c = link["request"].consent_request
                        if message.effect != c.effect or message.payload_digest != c.intent.payload_digest or not _worker_allow(message.effect):
                            reason = "identity-denied"
                        else:
                            fixture_row = con.execute("SELECT document FROM broker_frame_fixtures WHERE binding_id=? AND request_id=?",
                                                      (binding.binding_id, request_id)).fetchone()
                            fixture = _decode_worker(fixture_row[0], OfflineBrokerFrameFixture, _frame_fixture) if fixture_row else None
                            if fixture is None or fixture.message != message:
                                reason = "fixture-denied"
                            elif len(fixture.response_text) > min(spec.max_response_bytes, spec.max_output_bytes):
                                reason = "limit-exceeded"
                            else:
                                reason = None
                                response_text = fixture.response_text
                                response_digest, response_size = fixture.response_digest, len(response_text)
            outcome = "prepared" if reason is None else "denied"
            row = {"session_id": session_id, "frame_size": size, "frame_digest": digest, "request_id": request_id,
                   "outcome": outcome, "reason": reason, "response_digest": response_digest, "response_size": response_size,
                   "boot_id": clock["boot_id"], "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"],
                   "trusted": clock["trusted"], "audit_id": uuid4().hex, "outbox_id": uuid4().hex}
            event = _worker_frame_event(session, row)
            self._worker_capacity(con, ("broker_frame_decisions", "worker_audit", "worker_outbox"),
                                  3 * len(_json([row, event]).encode()))
            with _mutation(con, growth=True):
                self._worker_append_event(con, row, event)
                _require(con.execute("INSERT INTO broker_frame_decisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", tuple(row.values())).rowcount == 1)
                _require(con.execute("UPDATE worker_sessions SET closed=1 WHERE session_id=? AND closed=0", (session_id,)).rowcount == 1)
        # The bytes are materialized only after the transaction has committed
        # and closed. A failed response report is never grounds for replay.
        return _frame_result(session_id, row, status=outcome, response=response_text.encode("ascii") if response_text is not None else None)

    def claim_broker_offline(self, request: OfflineBrokerRequest, claim_id: str) -> dict:
        _broker_request(request)
        _id(claim_id)
        doc = _json(asdict(request))
        digest = _digest(doc)
        rid = request.broker_request_id
        result = _broker_claim_result(request, claim_id)
        with self._transaction() as con:
            fixture = con.execute("SELECT * FROM broker_requests WHERE broker_request_id=?", (rid,)).fetchone()
            c1 = con.execute("SELECT * FROM broker_decisions WHERE broker_request_id=?", (rid,)).fetchone()
            if (fixture is None or (fixture["document"], fixture["digest"]) != (doc, digest)
                    or c1 is None or json.loads(c1["response"])["outcome"] != "prepared"):
                return result
            c1_result, c1_evidence = json.loads(c1["response"]), json.loads(c1["evidence"])
            i = request.consent_request.intent
            prior = con.execute("SELECT * FROM broker_claim_decisions WHERE operation_id=? OR claim_id=?", (i.operation_id, claim_id)).fetchall()
            if prior:
                if len(prior) == 1 and (prior[0]["broker_request_id"], prior[0]["operation_id"], prior[0]["claim_id"], prior[0]["request_digest"]) == (rid, i.operation_id, claim_id, digest):
                    return {**json.loads(prior[0]["response"]), "status": "duplicate"}
                raise LedgerConflict("offline ledger conflict")
            if con.execute("SELECT 1 FROM claims WHERE claim_id=?", (claim_id,)).fetchone() is not None:
                raise LedgerConflict("offline ledger conflict")
            op = con.execute("SELECT * FROM operations WHERE operation_id=?", (i.operation_id,)).fetchone()
            use = con.execute("SELECT * FROM broker_capability_uses WHERE broker_request_id=?", (rid,)).fetchone()
            _require(op is not None and op["broker_request_id"] == rid and op["status"] == "prepared"
                     and op["intent"] == _document(i) and op["settlement_id"] is None
                     and op["admission_id"] == c1_result["admission_id"] == fixture["admission_id"]
                     and use is not None and tuple(use) == (request.consent_request.capability_id, rid, i.operation_id))
            admission = con.execute("SELECT * FROM admissions WHERE admission_id=?", (op["admission_id"],)).fetchone()
            _require(admission is not None and admission["used"] == 1 and admission["intent"] == op["intent"]
                     and admission["current_generation"] == i.lease_generation)
            for table in ("claims", "inbox", "settlements"):
                _require(con.execute(f"SELECT 1 FROM {table} WHERE operation_id=?", (i.operation_id,)).fetchone() is None)
            reservations = con.execute("SELECT * FROM reservations WHERE operation_id=? ORDER BY reservation_id", (i.operation_id,)).fetchall()
            own_ids = [r["reservation_id"] for r in reservations]
            own_hold = {r["window_id"]: r["amount"] for r in reservations}
            _require(own_ids == c1_result["reservation_ids"] and own_hold == {b.window_id: b.amount for b in i.bounds}
                     and all(r["is_worker"] == int(i.role not in MANAGERS) for r in reservations))
            evidence = {**_broker_evidence(con), "own_reservation_ids": own_ids, "includes_own_hold": True}
            if not _broker_identity(request):
                reason = "identity-mismatch"
            else:
                consent = self._evaluate_consent(con, request.consent_request, evidence)
                current, origin = evidence["clock"], c1_evidence["clock"]
                if (consent["status"] != "eligible" or evidence["current_generation"] != c1_evidence["current_generation"]
                        or evidence["security_epoch"] != c1_evidence["security_epoch"] or current is None
                        or current["boot_id"] != origin["boot_id"] or current["utc_ns"] < origin["utc_ns"]
                        or current["boottime_ns"] < origin["boottime_ns"]):
                    reason = "consent-denied"
                else:
                    quota = self._evaluate_quota(con, request.quota_request, evidence, own_hold=own_hold)
                    static_fields = ("window_id", "observation_id", "observation_digest", "start_utc_ns", "end_utc_ns", "cap", "manager_reserve", "bound")
                    same_windows = [tuple(w[k] for k in static_fields) for w in evidence["windows"]] == [tuple(w[k] for k in static_fields) for w in c1_evidence["windows"]]
                    reason = None if quota["status"] == "eligible" and same_windows else "quota-denied"
                    if reason is not None:
                        evidence["windows"] = []
            for table in ("broker_claim_decisions", "broker_claim_audit", "broker_claim_outbox"):
                _require(con.execute(f"SELECT count(*) FROM {table}").fetchone()[0] < MAX_ROWS)
            if reason is None:
                _event_capacity(con)
                _require(con.execute("SELECT count(*) FROM claims").fetchone()[0] < MAX_ROWS)
            page_bytes = con.execute("PRAGMA page_count").fetchone()[0] * con.execute("PRAGMA page_size").fetchone()[0]
            planned = 4 * len(_json([result, evidence]).encode())
            if reason is None:
                planned += 3 * len(_document(i).encode())
            _require(page_bytes + planned <= MAX_STATE)
            result.update(broker_audit_id=uuid4().hex, broker_outbox_id=uuid4().hex, reason=reason)
            with _mutation(con, growth=True):
                if reason is None:
                    claim = self._persist_claim(con, i, op["admission_id"], claim_id, evidence["clock"])
                    result.update(status="claimed", outcome="claimed", audit_id=claim["audit_id"], outbox_id=claim["outbox_id"],
                                  warning_window_ids=quota["warning_window_ids"])
                event = _json(_broker_claim_event(result, evidence))
                _require(con.execute("INSERT INTO broker_claim_audit VALUES (?,?,?)", (result["broker_audit_id"], rid, event)).rowcount == 1)
                _require(con.execute("INSERT INTO broker_claim_outbox VALUES (?,?,?,'pending')", (result["broker_outbox_id"], rid, event)).rowcount == 1)
                _require(con.execute("INSERT INTO broker_claim_decisions VALUES (?,?,?,?,?,?,?,?,?)", (rid, i.operation_id, claim_id, digest,
                            _json(result), _json(evidence), claim_id if reason is None else None, result["broker_audit_id"], result["broker_outbox_id"])).rowcount == 1)
                return result

    @staticmethod
    def _persist_claim(con, intent, admission_id, claim_id, clock):
        claim = {"claim_id": claim_id, "operation_id": intent.operation_id, "boot_id": clock["boot_id"],
                 "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"],
                 "audit_id": uuid4().hex, "outbox_id": uuid4().hex}
        _append_event(con, intent.operation_id, claim["audit_id"], claim["outbox_id"], _claim_event(intent, admission_id, claim))
        _require(con.execute("INSERT INTO claims VALUES (?,?,?,?,?,?,?)", tuple(claim.values())).rowcount == 1)
        _require(con.execute("UPDATE operations SET status='claimed' WHERE operation_id=? AND status='prepared'", (intent.operation_id,)).rowcount == 1)
        return claim

    def claim_offline(self, operation_id: str, claim_id: str) -> dict:
        _id(operation_id)
        _id(claim_id)
        with self._transaction() as con:
            scope = _broker_scope_from_db(con)
            _require(operation_id not in scope[1])
            marker = con.execute("SELECT intent,admission_id FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
            if marker is not None:
                _require(not _broker_overlap(scope, _decode_intent(marker["intent"]), marker["admission_id"]))
            if con.execute("SELECT 1 FROM broker_claim_decisions WHERE claim_id=?", (claim_id,)).fetchone() is not None:
                raise LedgerConflict("offline ledger conflict")
            old = con.execute("SELECT * FROM claims WHERE operation_id=? OR claim_id=?", (operation_id, claim_id)).fetchall()
            if old:
                if len(old) == 1 and (old[0]["operation_id"], old[0]["claim_id"]) == (operation_id, claim_id):
                    return _claim_response(old[0], "duplicate")
                raise LedgerConflict("offline ledger conflict")
            op = con.execute("SELECT * FROM operations WHERE operation_id=?", (operation_id,)).fetchone()
            _require(op is not None and op["status"] == "prepared")
            i = _decode_intent(op["intent"])
            _require(con.execute("SELECT 1 FROM pool_blocks WHERE pool_id=?", (i.pool_id,)).fetchone() is None)
            a = con.execute("SELECT * FROM admissions WHERE admission_id=?", (op["admission_id"],)).fetchone()
            clock = con.execute("SELECT * FROM clock").fetchone()
            security = con.execute("SELECT * FROM security").fetchone()
            _require(a is not None and a["used"] and a["intent"] == op["intent"] and not a["revoked"]
                     and a["current_generation"] == i.lease_generation and clock["trusted"]
                     and not security["locked"] and security["epoch"] == i.security_epoch)
            _require(clock["boot_id"] == a["boot_id"] and clock["utc_ns"] < a["expires_utc_ns"]
                     and clock["boottime_ns"] < a["expires_boottime_ns"])
            _event_capacity(con)
            with _mutation(con, growth=True):
                claim = self._persist_claim(con, i, op["admission_id"], claim_id, clock)
                return _claim_response(claim, "claimed")

    def record_offline_receipt(self, receipt: OfflineReceipt) -> dict:
        _offline_receipt(receipt)
        doc = _json(asdict(receipt))
        with self._transaction() as con:
            prior = con.execute("SELECT * FROM inbox WHERE event_id=? OR (source=? AND run_id=? AND (source_event_id=? OR sequence=?))",
                                (receipt.event_id, receipt.source, receipt.run_id, receipt.source_event_id, receipt.sequence)).fetchall()
            if prior:
                if len(prior) == 1 and prior[0]["document"] == doc:
                    return _result_response(prior[0], receipt, "duplicate")
                raise LedgerConflict("offline ledger conflict")
            f = con.execute("SELECT * FROM receipt_fixtures WHERE event_id=?", (receipt.event_id,)).fetchone()
            _require(f is not None and (f["document"], f["digest"]) == (doc, _digest(doc)))
            op = con.execute("SELECT * FROM operations WHERE operation_id=?", (receipt.operation_id,)).fetchone()
            _require(op is not None and op["status"] == "claimed")
            i = _decode_intent(op["intent"])
            claim = con.execute("SELECT * FROM claims WHERE operation_id=?", (receipt.operation_id,)).fetchone()
            clock = con.execute("SELECT * FROM clock").fetchone()
            cur = con.execute("SELECT * FROM cursors WHERE operation_id=?", (receipt.operation_id,)).fetchone()
            previous = None
            if cur:
                previous = _decode_receipt(con.execute("SELECT document FROM inbox WHERE event_id=?", (cur["event_id"],)).fetchone()[0])
                if receipt.sequence <= previous.sequence or previous.outcome != "unknown":
                    raise LedgerConflict("offline ledger conflict")
            _receipt_step(receipt, i, claim, clock, previous)
            _event_capacity(con)
            row = {"event_id": receipt.event_id, "operation_id": receipt.operation_id, "source": receipt.source,
                   "run_id": receipt.run_id, "source_event_id": receipt.source_event_id, "sequence": receipt.sequence,
                   "document": doc, "digest": _digest(doc), "audit_id": uuid4().hex, "outbox_id": uuid4().hex}
            with _mutation(con):
                _append_event(con, receipt.operation_id, row["audit_id"], row["outbox_id"],
                              _result_event(i, op["admission_id"], claim, receipt, row["audit_id"]))
                con.execute("INSERT INTO inbox VALUES (?,?,?,?,?,?,?,?,?,?)", tuple(row.values()))
                if cur is None:
                    con.execute("INSERT INTO cursors VALUES (?,?,?,?,?)", (receipt.source, receipt.run_id, receipt.operation_id,
                                receipt.sequence, receipt.event_id))
                else:
                    con.execute("UPDATE cursors SET sequence=?,event_id=? WHERE operation_id=?", (receipt.sequence, receipt.event_id, receipt.operation_id))
                return _result_response(row, receipt, "recorded")

    def settle_offline(self, settlement: OfflineSettlement) -> dict:
        _offline_settlement(settlement)
        doc = _json(asdict(settlement))
        with self._transaction() as con:
            prior = con.execute("SELECT * FROM settlements WHERE settlement_id=? OR operation_id=?",
                                (settlement.settlement_id, settlement.operation_id)).fetchall()
            if prior:
                if len(prior) == 1 and prior[0]["document"] == doc:
                    return _settlement_response(prior[0], "duplicate")
                raise LedgerConflict("offline ledger conflict")
            f = con.execute("SELECT * FROM settlement_fixtures WHERE settlement_id=?", (settlement.settlement_id,)).fetchone()
            _require(f is not None and (f["document"], f["digest"]) == (doc, _digest(doc)))
            op = con.execute("SELECT * FROM operations WHERE operation_id=?", (settlement.operation_id,)).fetchone()
            _require(op is not None and op["status"] == "claimed")
            cursor = con.execute("SELECT * FROM cursors WHERE operation_id=?", (settlement.operation_id,)).fetchone()
            _require(cursor is not None and cursor["event_id"] == settlement.receipt_event_id)
            receipt = _decode_receipt(con.execute("SELECT document FROM inbox WHERE event_id=?", (cursor["event_id"],)).fetchone()[0])
            i = _decode_intent(op["intent"])
            claim = con.execute("SELECT * FROM claims WHERE operation_id=?", (settlement.operation_id,)).fetchone()
            outcome = _settlement_outcome(settlement, i, receipt)
            ordinal = con.execute("SELECT COUNT(*) FROM settlements").fetchone()[0] + 1
            _require(ordinal <= MAX_ROWS)
            _event_capacity(con)
            row = {"settlement_id": settlement.settlement_id, "operation_id": settlement.operation_id,
                   "receipt_event_id": settlement.receipt_event_id, "document": doc, "digest": _digest(doc),
                   "outcome": outcome, "ordinal": ordinal, "audit_id": uuid4().hex, "outbox_id": uuid4().hex}
            with _mutation(con):
                _append_event(con, settlement.operation_id, row["audit_id"], row["outbox_id"],
                              _settlement_event(i, op["admission_id"], claim, receipt, settlement, outcome, row))
                _require(con.execute("INSERT INTO settlements VALUES (?,?,?,?,?,?,?,?,?)", tuple(row.values())).rowcount == 1)
                _require(con.execute("UPDATE operations SET settlement_id=? WHERE operation_id=? AND settlement_id IS NULL",
                                     (settlement.settlement_id, settlement.operation_id)).rowcount == 1)
                if outcome == "overrun" and con.execute("SELECT 1 FROM pool_blocks WHERE pool_id=?", (i.pool_id,)).fetchone() is None:
                    _require(con.execute("INSERT INTO pool_blocks VALUES (?,?)", (i.pool_id, settlement.settlement_id)).rowcount == 1)
                return _settlement_response(row, outcome)

    def ack_offline_outbox(self, outbox_id: str, ack_id: str) -> dict:
        _id(outbox_id)
        _id(ack_id)
        with self._transaction() as con:
            old = con.execute("SELECT * FROM acks WHERE outbox_id=? OR ack_id=?", (outbox_id, ack_id)).fetchall()
            if old:
                if len(old) != 1 or (old[0]["outbox_id"], old[0]["ack_id"]) != (outbox_id, ack_id):
                    raise LedgerConflict("offline ledger conflict")
                status = "duplicate"
            else:
                _require(con.execute("SELECT 1 FROM outbox WHERE outbox_id=?", (outbox_id,)).fetchone() is not None)
                _require(con.execute("SELECT count(*) FROM acks").fetchone()[0] < MAX_ROWS)
                with _mutation(con):
                    _require(con.execute("INSERT INTO acks VALUES (?,?)", (ack_id, outbox_id)).rowcount == 1)
                    _require(con.execute("UPDATE outbox SET delivery_status='delivered',ack_id=? WHERE outbox_id=? AND delivery_status='pending' AND ack_id IS NULL",
                                         (ack_id, outbox_id)).rowcount == 1)
                status = "acknowledged"
            return {"status": status, "outbox_id": outbox_id, "ack_id": ack_id, "dispatch_allowed": False}

    def snapshot(self) -> dict:
        with self._transaction(write=False) as con:
            result = {"schema_version": SCHEMA_VERSION, "authority_kind": "offline-synthetic",
                      "workspace": str(self.workspace), "dispatch_allowed": False}
            anchor = con.execute("SELECT * FROM security_history").fetchone()
            result["security_history"] = (None if anchor is None else {
                "initial_epoch": anchor["initial_epoch"], "initial_locked": bool(anchor["initial_locked"]),
                "initial_clock": json.loads(anchor["initial_clock"]), "head_seq": anchor["head_seq"], "head_incident_id": anchor["head_incident_id"]})
            result["security_incident_fixtures"] = _rows(con, "security_incident_fixtures", "incident_id")
            for fixture in result["security_incident_fixtures"]:
                fixture.pop("document")
            result["security_incidents"] = [{**json.loads(r["response"]), "ordinal": r["ordinal"], "prev_incident_id": r["prev_incident_id"],
                "trigger_clock": json.loads(r["trigger_clock"]), "manifest": json.loads(r["manifest_document"]) if r["manifest_document"] else None,
                "manifest_digest": r["manifest_digest"], "registered_run_ids": json.loads(r["event"])["registered_run_ids"]}
                for r in con.execute("SELECT * FROM security_incidents ORDER BY ordinal")]
            result["security_audit"] = [{"event_id": r["event_id"], "event": json.loads(r["event"])}
                                        for r in con.execute("SELECT * FROM security_audit ORDER BY event_id")]
            result["security_outbox"] = [{"outbox_id": r["outbox_id"], "event": json.loads(r["event"]), "delivery_status": r["delivery_status"]}
                                         for r in con.execute("SELECT * FROM security_outbox ORDER BY outbox_id")]
            result["untracked_claim_ids"] = _untracked_claims(con)
            for table, order in (("tasks", "project_id,task_id"), ("attempts", "project_id,task_id,attempt_id"),
                                 ("runs", "run_id"), ("admissions", "admission_id"), ("windows", "window_id"),
                                 ("reservations", "reservation_id"), ("operations", "operation_id"),
                                 ("audit", "event_id"), ("outbox", "outbox_id"), ("claims", "claim_id"),
                                 ("inbox", "source,run_id,sequence"), ("cursors", "source,run_id"), ("acks", "ack_id"),
                                 ("settlements", "ordinal"), ("pool_blocks", "pool_id")):
                result[table] = _rows(con, table, order)
            result["receipt_fixtures"] = [dict(r) for r in con.execute("SELECT event_id,digest FROM receipt_fixtures ORDER BY event_id")]
            result["settlement_fixtures"] = [dict(r) for r in con.execute("SELECT settlement_id,digest FROM settlement_fixtures ORDER BY settlement_id")]
            result["quota_requests"] = [dict(r) for r in con.execute("SELECT request_id,digest FROM quota_requests ORDER BY request_id")]
            result["broker_requests"] = [dict(r) for r in con.execute("SELECT broker_request_id,digest FROM broker_requests ORDER BY broker_request_id")]
            result["broker_decisions"] = [{**json.loads(r["response"]), "request_digest": r["request_digest"],
                                           "evidence": json.loads(r["evidence"])}
                                          for r in con.execute("SELECT * FROM broker_decisions ORDER BY broker_request_id")]
            result["broker_audit"] = [{"event_id": r["event_id"], "event": json.loads(r["event"])}
                                      for r in con.execute("SELECT * FROM broker_audit ORDER BY event_id")]
            result["broker_outbox"] = [{"outbox_id": r["outbox_id"], "event": json.loads(r["event"]), "delivery_status": r["delivery_status"]}
                                       for r in con.execute("SELECT * FROM broker_outbox ORDER BY outbox_id")]
            result["broker_claim_decisions"] = [{**json.loads(r["response"]), "request_digest": r["request_digest"],
                                                 "evidence": json.loads(r["evidence"])}
                                                for r in con.execute("SELECT * FROM broker_claim_decisions ORDER BY broker_request_id")]
            result["broker_claim_audit"] = [{"event_id": r["event_id"], "event": json.loads(r["event"])}
                                            for r in con.execute("SELECT * FROM broker_claim_audit ORDER BY event_id")]
            result["broker_claim_outbox"] = [{"outbox_id": r["outbox_id"], "event": json.loads(r["event"]), "delivery_status": r["delivery_status"]}
                                             for r in con.execute("SELECT * FROM broker_claim_outbox ORDER BY outbox_id")]
            result["worker_specs"] = [{**json.loads(r["document"]), "digest": r["digest"], "desired": _worker_desired_policy(),
                                       "actual_evidence": _worker_actual_evidence(), "actual_runtime_verified": False}
                                      for r in con.execute("SELECT * FROM worker_specs ORDER BY spec_id")]
            result["worker_bindings"] = [{**json.loads(r["document"]), "digest": r["digest"], "actual_ownership": _worker_ownership(),
                                          "actual_runtime_verified": False}
                                         for r in con.execute("SELECT * FROM worker_bindings ORDER BY binding_id")]
            result["broker_frame_fixtures"] = [dict(r) for r in con.execute("SELECT binding_id,request_id,digest FROM broker_frame_fixtures ORDER BY binding_id,request_id")]
            result["worker_sessions"] = _rows(con, "worker_sessions", "session_id")
            for row in result["worker_sessions"]:
                row.update(closed=bool(row["closed"]), status="closed" if row["closed"] else "bound",
                           actual_ownership=_worker_ownership(), actual_runtime_verified=False, dispatch_allowed=False)
            result["broker_frame_decisions"] = _rows(con, "broker_frame_decisions", "session_id")
            for row in result["broker_frame_decisions"]:
                row.update(trusted=bool(row["trusted"]), delivery="unknown" if row["outcome"] == "prepared" else "none", dispatch_allowed=False)
            result["worker_audit"] = [{"event_id": r["event_id"], "event": json.loads(r["event"])}
                                      for r in con.execute("SELECT * FROM worker_audit ORDER BY event_id")]
            result["worker_outbox"] = [{"outbox_id": r["outbox_id"], "event": json.loads(r["event"]), "delivery_status": r["delivery_status"]}
                                       for r in con.execute("SELECT * FROM worker_outbox ORDER BY outbox_id")]
            result["watchdog_configs"] = [{**json.loads(r["document"]), "digest": r["digest"]}
                                          for r in con.execute("SELECT * FROM watchdog_configs ORDER BY config_id")]
            result["watch_run_fixtures"] = [{**json.loads(r["document"]), "digest": r["digest"]}
                                             for r in con.execute("SELECT * FROM watch_run_fixtures ORDER BY run_id")]
            result["watch_event_fixtures"] = [dict(r) for r in con.execute("SELECT event_id,digest FROM watch_event_fixtures ORDER BY event_id")]
            run_map = {r["run_id"]: r for r in result["watch_run_fixtures"]}
            config_map = {r["config_id"]: r for r in result["watchdog_configs"]}
            result["watch_runs"] = []
            for row in con.execute("SELECT * FROM watch_runs ORDER BY run_id"):
                marker = _watch_marker(row)
                run = run_map[marker["run_id"]]
                config = config_map[run["config_id"]]
                disconnect = _watch_deadline(marker["last_contact_clock"], config["disconnect_ns"])
                pause = _watch_deadline(marker["pause_clock"], config["pause_ns"])
                result["watch_runs"].append({**{k: v for k, v in run.items() if k != "digest"}, **marker,
                    "fenced": bool(marker["fenced"]), "checkpoint_required": bool(marker["checkpoint_required"]),
                    "disconnect_deadline": disconnect, "pause_deadline": pause,
                    "termination_state": "Unknown", "actual_runtime_verified": False, "dispatch_allowed": False})
            result["watch_events"] = [{**json.loads(r["document"]), "digest": r["digest"], "ordinal": r["ordinal"],
                                       "observed_clock": json.loads(r["observed_clock"])} for r in con.execute("SELECT * FROM watch_events ORDER BY run_id,ordinal")]
            result["watch_stops"] = [{**json.loads(r["event"]), "audit_id": r["audit_id"], "outbox_id": r["outbox_id"]}
                                      for r in con.execute("SELECT * FROM watch_stops ORDER BY run_id")]
            result["watch_audit"] = [{"event_id": r["event_id"], "event": json.loads(r["event"])} for r in con.execute("SELECT * FROM watch_audit ORDER BY event_id")]
            result["watch_outbox"] = [{"outbox_id": r["outbox_id"], "event": json.loads(r["event"]), "delivery_status": r["delivery_status"]}
                                      for r in con.execute("SELECT * FROM watch_outbox ORDER BY outbox_id")]
            for table, key in (("quota_policies", "policy_id"), ("quota_observations", "observation_id")):
                result[table] = _rows(con, table, key)
                for row in result[table]:
                    document = row.pop("document")
                    row.update(json.loads(document))
                    if table == "quota_observations":
                        row["freshness"] = _quota_freshness(_decode_quota(document, OfflineQuotaObservation, _quota_observation),
                                                          con.execute("SELECT * FROM clock").fetchone())
            for table, key, _, _ in CONSENT_FIXTURES:
                if table == "revocation_fixtures":
                    result[table] = [dict(r) for r in con.execute("SELECT command_id,digest FROM revocation_fixtures ORDER BY command_id")]
                    continue
                result[table] = _rows(con, table, key)
                for row in result[table]:
                    row.update(json.loads(row.pop("document")))
                    if table == "decisions":
                        row["revoked"] = bool(row["revoked"])
            result["revocations"] = _rows(con, "revocations", "command_id")
            for row in result["revocations"]:
                row.update(json.loads(row.pop("document")))
                row["trusted"] = bool(row["trusted"])
            for table, key in (("consent_audit", "event_id"), ("consent_outbox", "outbox_id")):
                result[table] = _rows(con, table, key)
                for row in result[table]:
                    row.update(json.loads(row.pop("event")))
                    row["audit_id"] = row["event_id"]
            for table in ("clock", "security"):
                row = con.execute(f"SELECT * FROM {table}").fetchone()
                result[table] = dict(row) if row else None
                if row:
                    del result[table]["singleton"]
                    key = "trusted" if table == "clock" else "locked"
                    result[table][key] = bool(result[table][key])
            accounting = _accounting(result["windows"], result["reservations"], result["settlements"])
            for w in result["windows"]:
                w["initial_spent"] = w["spent"]
                w["initial_worker_spent"] = w["worker_spent"]
                w.update({key: value for key, value in accounting[w["window_id"]].items() if key not in {"has_reservation", "has_worker"}})
            settlement_rows = {}
            for row in result["settlements"]:
                s = _decode_settlement(row.pop("document"))
                amounts = {b.window_id: b.amount for b in s.usage}
                settlement_rows[s.operation_id] = (row["outcome"], amounts)
                row.update(usage=[asdict(b) for b in s.usage], evidence_digest=s.evidence_digest)
            for row in result["pool_blocks"]:
                row.update(blocked=True, first_settlement_id=row["settlement_id"])
            for a in result["admissions"]:
                i = json.loads(a.pop("intent"))
                a.update(used=bool(a["used"]), revoked=bool(a["revoked"]), epoch=i["security_epoch"],
                         generation=i["lease_generation"], intent=i)
            claims = {c["operation_id"]: c for c in result["claims"]}
            latest = {}
            for r in result["inbox"]:
                r.update(json.loads(r.pop("document")))
                latest[r["operation_id"]] = r
            for o in result["operations"]:
                o["intent"] = json.loads(o["intent"])
                claim = claims.get(o["operation_id"])
                r = latest.get(o["operation_id"])
                o.update(claim_id=claim["claim_id"] if claim else None,
                         outcome=r["outcome"] if r else ("unknown" if claim else None),
                         source=r["source"] if r else None, external_ref=r["external_ref"] if r else None)
                o["settlement_outcome"] = settlement_rows.get(o["operation_id"], (None, {}))[0]
                if claim:
                    claim.update(outcome=o["outcome"], source=o["source"], external_ref=o["external_ref"])
            for r in result["reservations"]:
                r["is_worker"] = bool(r["is_worker"])
                outcome, amounts = settlement_rows.get(r["operation_id"], (None, {}))
                r["reservation_status"] = {None: "held", "settled": "settled", "overrun": "overrun-held"}[outcome]
                r["actual_amount"] = amounts.get(r["window_id"])
            for table in ("audit", "outbox"):
                for row in result[table]:
                    row.update(json.loads(row.pop("event")))
                    row["audit_id"] = row["event_id"]
            for row in result["outbox"]:
                row["status"] = row["delivery_status"]
            return result
