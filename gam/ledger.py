"""Offline synthetic transaction ledger; never grants dispatch authority.

Static path checks assume a quiescent Core-owned workspace. Concurrent
filesystem substitution and OS-level isolation require later independent gates.
"""

from contextlib import contextmanager, closing
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from uuid import uuid4

from . import REVISION
from .paths import absent, checked, regular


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


APP_ID = int.from_bytes(b"GAML", "big")
SCHEMA_VERSION = 1
MAX_INT = (1 << 63) - 1
MAX_STATE = 64 * 1024 * 1024
MAX_ROWS = 4096
MANAGERS = {"general-manager", "project-manager"}
ROLES = MANAGERS | {"researcher", "tester", "coder", "reviewer", "assistant"}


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
    f"CREATE TABLE operations (operation_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, task_id TEXT NOT NULL, idempotency_key TEXT NOT NULL, admission_id TEXT UNIQUE NOT NULL REFERENCES admissions(admission_id), run_id TEXT UNIQUE NOT NULL REFERENCES runs(run_id), intent TEXT NOT NULL, intent_digest TEXT NOT NULL, {STATUS}, UNIQUE(project_id,task_id,idempotency_key))",
    f"CREATE TABLE reservations (reservation_id TEXT PRIMARY KEY, operation_id TEXT NOT NULL REFERENCES operations(operation_id), window_id TEXT NOT NULL REFERENCES windows(window_id), {_uint_column('amount')}, {_bool_column('is_worker')}, UNIQUE(operation_id,window_id))",
    "CREATE TABLE audit (event_id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), event TEXT NOT NULL)",
    "CREATE TABLE outbox (outbox_id TEXT PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL REFERENCES operations(operation_id), event TEXT NOT NULL)",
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


def _rows(con, table, order):
    return [dict(row) for row in con.execute(f"SELECT * FROM {table} ORDER BY {order}")]


def _event(intent, admission_id, clock, event_id):
    return {**asdict(intent), "event_type": "dispatch.prepared", "notification_required": True,
            "utc_ns": clock["utc_ns"], "boottime_ns": clock["boottime_ns"], "boot_id": clock["boot_id"],
            "admission_id": admission_id, "event_id": event_id}


def _validate_state(con):
    """Check the complete WP1A state, including invariants beyond SQLite FKs.

    This detects malformed or incomplete state, not coherent Core tampering.
    No receipt or new reservation is safe on a partially persisted history.
    """
    tables = ("clock", "security", "windows", "admissions", "tasks", "attempts", "runs",
              "operations", "reservations", "audit", "outbox")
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
    audits = {r["operation_id"]: r for r in rows["audit"]}
    outboxes = {r["operation_id"]: r for r in rows["outbox"]}
    reservations = {}
    totals = {}
    for r in rows["reservations"]:
        _id(r["reservation_id"])
        _integer(r["amount"])
        _require(type(r["is_worker"]) is int and r["is_worker"] in (0, 1))
        _require(r["window_id"] in windows)
        reservations.setdefault(r["operation_id"], {})[r["window_id"]] = (r["amount"], r["is_worker"])
        total, worker, has_worker = totals.get(r["window_id"], (0, 0, False))
        totals[r["window_id"]] = (total + r["amount"], worker + r["amount"] * r["is_worker"], has_worker or bool(r["is_worker"]))
    for window_id, (total, worker, has_worker) in totals.items():
        w = windows[window_id]
        _require(w.spent + total <= w.cap)
        if has_worker:
            _require(w.worker_spent + worker <= w.cap - w.manager_reserve)
    used = set()
    for r in rows["operations"]:
        i = _decode_intent(r["intent"])
        op = i.operation_id
        key = (i.project_id, i.task_id)
        attempt_key = (*key, i.attempt_id)
        aid = r["admission_id"]
        _require((r["operation_id"], r["project_id"], r["task_id"], r["idempotency_key"], r["run_id"], r["status"])
                 == (op, *key, i.idempotency_key, i.run_id, "prepared"))
        _require(r["intent_digest"] == hashlib.sha256(r["intent"].encode()).hexdigest())
        _require(aid in admissions and aid not in used)
        a, consumed = admissions[aid]
        _require(consumed and a.intent == i and not a.revoked and a.current_generation == i.lease_generation
                 and security["epoch"] == i.security_epoch and not security["locked"])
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
        _require(op in audits and op in outboxes)
        audit, outbox = audits.pop(op), outboxes.pop(op)
        _id(audit["event_id"])
        _id(outbox["outbox_id"])
        _require(audit["event"] == outbox["event"] and type(audit["event"]) is str)
        event = json.loads(audit["event"])
        _require(type(event) is dict)
        sample = ClockSample(event.get("boot_id"), event.get("utc_ns"), event.get("boottime_ns"))
        _clock(sample)
        _require(sample.boot_id == a.boot_id == clock["boot_id"] and sample.utc_ns <= clock["utc_ns"]
                 and sample.boottime_ns <= clock["boottime_ns"] and sample.utc_ns < a.expires_utc_ns
                 and sample.boottime_ns < a.expires_boottime_ns)
        _require(audit["event"] == _json(_event(i, aid, asdict(sample), audit["event_id"])))
        active = {w.window_id for w in windows.values() if w.pool_id == i.pool_id and w.start_utc_ns <= sample.utc_ns < w.end_utc_ns}
        _require(active == set(expected_bounds))
    _require(not any((tasks, attempts, runs, reservations, audits, outboxes)))
    _require(used == {aid for aid, (_, consumed) in admissions.items() if consumed})


class Ledger:
    """A local offline-synthetic ledger, with no capability to execute effects."""

    def __init__(self, workspace: str | Path, db_path: str | Path, *, initialize: bool = False):
        _boolean(initialize)
        try:
            self.workspace = checked(workspace)
            self.db = checked(db_path, self.workspace)
            self._check_path(new=initialize)
            if initialize:
                _require(absent(self.db))
                # Only create absent private state directories within the workspace.
                parent = self.workspace
                for part in self.db.parent.relative_to(self.workspace).parts:
                    parent /= part
                    parent.mkdir(mode=0o700, exist_ok=True)
                self._check_path(new=True)
                os.close(os.open(self.db, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600))
                with self._transaction(create=True):
                    pass
            else:
                with self._transaction(write=False):
                    pass
        except (ValueError, TypeError):
            raise LedgerRejected("offline ledger rejected") from None
        except OSError:
            raise LedgerStorageError("offline ledger storage failed") from None

    def _check_path(self, *, new=False, empty=False):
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
        for suffix in ("-journal", "-wal", "-shm"):
            _require(absent(Path(str(self.db) + suffix)))
        if absent(self.db):
            _require(new and not empty)
            return
        info = self.db.lstat()
        _require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
                 and stat.S_IMODE(info.st_mode) == 0o600 and info.st_size <= MAX_STATE)
        if empty:
            _require(info.st_size == 0)
            return
        regular(info, MAX_STATE)
        with os.fdopen(os.open(self.db, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
            header = stream.read(100)
        _require(header.startswith(b"SQLite format 3\0") and header[18:20] == b"\1\1"
                 and int.from_bytes(header[68:72], "big") == APP_ID)

    @contextmanager
    def _transaction(self, *, create=False, write=True):
        try:
            self._check_path(empty=create)
            mode = "rw" if write else "ro"
            with closing(sqlite3.connect(self.db.as_uri() + "?mode=" + mode, uri=True, timeout=1)) as con:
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
                              locked: bool = False) -> None:
        _clock(clock)
        _integer(security_epoch)
        _boolean(locked)
        _tuple(windows, WindowLimit)
        _tuple(admissions, OfflineAdmission)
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
        _require(len({a.admission_id for a in admissions}) == len(admissions))
        with self._transaction() as con:
            _require(all(con.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone() is None
                         for table in ("clock", "security", "windows", "admissions", "operations", "tasks")))
            con.execute("INSERT INTO clock VALUES (1,?,?,?,1)", (clock.boot_id, clock.utc_ns, clock.boottime_ns))
            con.execute("INSERT INTO security VALUES (1,?,?)", (security_epoch, locked))
            con.executemany("INSERT INTO windows VALUES (?,?,?,?,?,?,?,?,?)", [tuple(asdict(w).values()) for w in windows])
            con.executemany("INSERT INTO admissions VALUES (?,?,?,?,?,?,?,0)", [
                (a.admission_id, _document(a.intent), a.boot_id, a.expires_utc_ns,
                 a.expires_boottime_ns, a.current_generation, a.revoked) for a in admissions])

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
        outbox = [r[0] for r in con.execute("SELECT outbox_id FROM outbox WHERE operation_id=? ORDER BY outbox_id", (intent.operation_id,))]
        return {"status": status, "operation_id": intent.operation_id, "project_id": intent.project_id,
                "task_id": intent.task_id, "attempt_id": intent.attempt_id, "run_id": intent.run_id,
                "reservation_ids": reservations, "outbox_ids": outbox, "dispatch_allowed": False}

    def prepare(self, intent: DispatchIntent, admission_id: str) -> dict:
        _intent(intent)
        _id(admission_id)
        document = _document(intent)
        digest = hashlib.sha256(document.encode()).hexdigest()
        with self._transaction() as con:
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
            for bound in intent.bounds:
                w = active[bound.window_id]
                total, workers = self._reserved(con, bound.window_id)
                _require(w["spent"] + total + bound.amount <= w["cap"])
                if worker:
                    _require(w["worker_spent"] + workers + bound.amount <= w["cap"] - w["manager_reserve"])
            _require(con.execute("SELECT COUNT(*) FROM operations").fetchone()[0] < MAX_ROWS)
            # All policy, quota and conflict checks precede this boundary.
            # Any failure during persistence is a storage failure, not a
            # policy denial. The enclosing transaction rolls back every row.
            try:
                return self._persist_prepared(con, intent, admission_id, document, digest, clock, worker)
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
        con.execute("INSERT INTO operations VALUES (?,?,?,?,?,?,?,?,?)", (intent.operation_id, *scope,
                    intent.idempotency_key, admission_id, intent.run_id, document, digest, "prepared"))
        for bound in intent.bounds:
            con.execute("INSERT INTO reservations VALUES (?,?,?,?,?)", (uuid4().hex, intent.operation_id, bound.window_id, bound.amount, worker))
        eid = uuid4().hex
        event = _event(intent, admission_id, clock, eid)
        con.execute("INSERT INTO audit VALUES (?,?,?)", (eid, intent.operation_id, _json(event)))
        con.execute("INSERT INTO outbox VALUES (?,?,?)", (uuid4().hex, intent.operation_id, _json(event)))
        _validate_state(con)
        return self._receipt(con, intent, "prepared")

    @staticmethod
    def _reserved(con, window_id):
        rows = con.execute("SELECT amount,is_worker FROM reservations WHERE window_id=?", (window_id,))
        total = workers = 0
        for amount, is_worker in rows:
            total += amount
            workers += amount if is_worker else 0
        return total, workers

    def snapshot(self) -> dict:
        with self._transaction(write=False) as con:
            result = {"schema_version": SCHEMA_VERSION, "authority_kind": "offline-synthetic",
                      "workspace": str(self.workspace), "dispatch_allowed": False}
            for table, order in (("tasks", "project_id,task_id"), ("attempts", "project_id,task_id,attempt_id"),
                                 ("runs", "run_id"), ("admissions", "admission_id"), ("windows", "window_id"),
                                 ("reservations", "reservation_id"), ("operations", "operation_id"),
                                 ("audit", "event_id"), ("outbox", "outbox_id")):
                result[table] = _rows(con, table, order)
            for table in ("clock", "security"):
                row = con.execute(f"SELECT * FROM {table}").fetchone()
                result[table] = dict(row) if row else None
                if row:
                    del result[table]["singleton"]
                    key = "trusted" if table == "clock" else "locked"
                    result[table][key] = bool(result[table][key])
            for w in result["windows"]:
                w["reserved_total"], w["reserved_worker"] = self._reserved(con, w["window_id"])
            for a in result["admissions"]:
                i = json.loads(a.pop("intent"))
                a.update(used=bool(a["used"]), revoked=bool(a["revoked"]), epoch=i["security_epoch"],
                         generation=i["lease_generation"], intent=i)
            for o in result["operations"]:
                o["intent"] = json.loads(o["intent"])
            for r in result["reservations"]:
                r["is_worker"] = bool(r["is_worker"])
            for table in ("audit", "outbox"):
                for row in result[table]:
                    row.update(json.loads(row.pop("event")))
            return result
