"""Private, workspace-bound SQLite state. Only import can initialize it."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import stat
from uuid import uuid4

from . import REVISION
from .paths import absent, checked, regular, require


APP_ID = int.from_bytes(b"GAM1", "big")
MAX_STATE = 64 * 1024 * 1024
SCHEMA = (
    "CREATE TABLE scope (workspace TEXT PRIMARY KEY, db_path TEXT NOT NULL)",
    "CREATE TABLE projects (project_id TEXT PRIMARY KEY, path TEXT UNIQUE NOT NULL, "
    "harness_revision TEXT NOT NULL)",
    "CREATE TABLE plans (project_id TEXT PRIMARY KEY REFERENCES projects(project_id), "
    "document TEXT NOT NULL)",
)


def state_path(workspace, value):
    db = checked(value, workspace)
    require(db != workspace and ".git" not in db.relative_to(workspace).parts)
    # Check every existing directory before making the first missing one.
    parent = workspace
    for name in db.relative_to(workspace).parts:
        info = parent.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
                and not info.st_mode & 0o022)
        if parent == db.parent:
            require(stat.S_IMODE(info.st_mode) == 0o700)
        require(absent(parent / ".git"))
        parent /= name
        if absent(parent):
            break
    for suffix in ("-journal", "-wal", "-shm"):
        require(absent(Path(str(db) + suffix)))
    if not absent(db):
        info = db.lstat()
        regular(info, MAX_STATE)
        require(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) == 0o600)
        # Opening a WAL database can itself create sidecars. Check the SQLite
        # read/write versions and application marker before involving SQLite.
        fd = os.open(db, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            header = stream.read(100)
        require(header.startswith(b"SQLite format 3\0") and header[18:20] == b"\1\1")
        require(int.from_bytes(header[68:72], "big") == APP_ID)
    return db


def initialize(db, workspace, con, new):
    con.execute("PRAGMA foreign_keys = ON")
    require(con.execute("PRAGMA foreign_keys").fetchone() == (1,))
    con.execute("PRAGMA trusted_schema = OFF")
    con.execute("PRAGMA temp_store = MEMORY")
    page_size = con.execute("PRAGMA page_size").fetchone()[0]
    con.execute(f"PRAGMA max_page_count = {MAX_STATE // page_size}")
    con.execute("BEGIN IMMEDIATE")
    scope = (str(workspace), str(db))
    if new:
        con.execute(f"PRAGMA application_id = {APP_ID}")
        for statement in SCHEMA:
            con.execute(statement)
        con.execute("INSERT INTO scope VALUES (?, ?)", scope)
    else:
        sql = "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY rowid"
        require(tuple(row[0] for row in con.execute(sql)) == SCHEMA)
        require(con.execute("SELECT * FROM scope").fetchall() == [scope])


def store(workspace, db, *, repo=None, plan=None):
    new = absent(db)
    if new:
        require(repo is not None)
        parent = workspace
        for name in db.parent.relative_to(workspace).parts:
            parent /= name
            parent.mkdir(mode=0o700, exist_ok=True)
        state_path(workspace, db)  # Recheck actual directory modes before creation.
        os.close(os.open(db, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    with closing(sqlite3.connect(db.as_uri() + "?mode=rw", uri=True)) as con, con:
        initialize(db, workspace, con, new)
        if repo is not None:
            return import_project(con, repo)
        save_plan(con, plan)


def import_project(con, repo):
    path = str(repo)
    row = con.execute("SELECT project_id, harness_revision FROM projects WHERE path = ?",
                      (path,)).fetchone()
    if row is None:
        pid = str(uuid4())
        con.execute("INSERT INTO projects VALUES (?, ?, ?)", (pid, path, REVISION))
    else:
        pid, revision = row
        require(revision == REVISION)
    return {"project_id": pid, "path": path, "harness_revision": REVISION}


def save_plan(con, plan):
    pid = plan["project_id"]
    query = "SELECT harness_revision FROM projects WHERE project_id = ?"
    row = con.execute(query, (pid,)).fetchone()
    require(row == (plan["requirement_revision"],))
    # Store a whole immutable snapshot. Key order is immaterial, task order is not.
    document = json.dumps(plan, sort_keys=True, allow_nan=False, ensure_ascii=False)
    prior = con.execute("SELECT document FROM plans WHERE project_id = ?", (pid,)).fetchone()
    if prior is None:
        con.execute("INSERT INTO plans VALUES (?, ?)", (pid, document))
    else:
        require(prior == (document,))
