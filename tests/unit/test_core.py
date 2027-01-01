"""Public CLI regressions using disposable local projects and synthetic evidence."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest


REV = "2027-01-02.1"


def fields(values):
    return "".join(f"{key} = {json.dumps(value)}\n" for key, value in values.items())


def task(name, **changes):
    return dict(
        task_id=name, parent_ids=[], dependency_ids=[], goal="Make a change",
        prohibited_changes=["CI"], priority=0, deadline="2027-01-02T12:30:00Z",
        weight=1.25, role="coder", tools=[], required_context=["task.md"], budget=0,
    ) | changes


class Core(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.workspace = self.root / "space"
        self.workspace.mkdir(mode=0o700)
        self.repo = self.workspace / "user project"
        self.repo.mkdir()
        self.db = self.workspace / "state" / "gam.sqlite"
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(HOME=str(self.root), GIT_CONFIG_NOSYSTEM="1",
                        XDG_CONFIG_HOME=str(self.root), GIT_CONFIG_GLOBAL=os.devnull)
        self.git("init", "-q", "-b", "main", "--object-format=sha1")
        self.meta = self.repo / ".git"
        self.manifest = self.workspace / "input.toml"

    def git(self, *args):
        return subprocess.check_output(["git", *args], env=self.env, cwd=self.repo)

    def cli(self, *args, ok=True, env=None):
        result = subprocess.run(
            [sys.executable, "-B", "-m", "gam", "--workspace", self.workspace,
             "--db", self.db, *args], capture_output=True, env=env or self.env, timeout=8,
        )
        self.assertEqual(result.stderr, b"")
        self.assertEqual(result.returncode == 0, ok, result.stdout)
        self.assertNotIn(b"SECRET", result.stdout)
        data = json.loads(result.stdout)
        self.assertIsInstance(data, dict)
        if not ok:
            self.assertIn("error", data)
        if "validate-admission" in args:
            self.assertIs(data["dispatch_allowed"], False)
        return data

    def project(self, *, repo=None, rev=REV, **kwargs):
        return self.cli("import-project", repo or self.repo, "--harness-revision", rev, **kwargs)

    def test_dirty_import_is_inert_and_stable(self):
        file = self.repo / "tracked"
        file.write_text("first")
        self.git("add", "tracked")
        self.git("-c", "user.name=Fixture", "-c", "user.email=user@example.invalid",
                 "commit", "-qm", "initial")
        file.write_text("staged")
        self.git("add", "tracked")
        file.write_text("unstaged")
        (self.repo / "other").write_text("untracked")
        flag = self.root / "called"
        self.git("config", "core.fsmonitor", f"touch '{flag}'")
        self.git("config", "filter.x.clean", f"touch '{flag}'")
        (self.repo / ".gitattributes").write_text("* filter=x")
        env = self.env | {"GIT_DIR": str(self.root / "fake"),
                          "GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "core.worktree",
                          "GIT_CONFIG_VALUE_0": str(self.root), "PATH": ""}

        def snapshot():
            return {p: (p.read_bytes(), p.stat().st_mtime_ns, p.stat().st_mode)
                    for p in self.repo.rglob("*") if p.is_file()}

        before = snapshot()
        data = self.project(env=env)
        self.assertEqual(self.project(), data)
        self.assertTrue(data["project_id"])
        self.assertEqual(data["path"], str(self.repo))
        self.assertEqual(data["harness_revision"], REV)
        self.assertEqual(before, snapshot())
        self.assertFalse(flag.exists())
        self.assertEqual(stat.S_IMODE(self.db.stat().st_mode), 0o600)

    def test_hostile_metadata(self):
        for filename, payload in [
            ("config", '[include]\n path = /SECRET'),
            ("config", '[InClUdEIf "gitdir:*"]\n path = /SECRET'),
            ("config", '[CoRe]\n WorkTree = ../SECRET'),
            ("HEAD", "ref: refs/heads/../../SECRET\n"),
            ("HEAD", "ref: refs/heads/x\nignored\n"),
            ("objects/info/alternates", "/SECRET"),
            ("commondir", "../SECRET"),
        ]:
            with self.subTest(filename=filename, payload=payload):
                path = self.meta / filename
                old = path.read_bytes() if path.exists() else None
                path.write_text(payload)
                self.project(ok=False)
                if old is None:
                    path.unlink()
                else:
                    path.write_bytes(old)
        self.assertFalse(self.db.exists())

    def test_unsafe_git_files(self):
        self.meta.chmod(0o777)
        self.project(ok=False)
        self.meta.chmod(0o700)
        for name in ["config", "HEAD", "objects/info", "refs/heads"]:
            with self.subTest(name=name):
                path = self.meta / name
                target = self.workspace / path.name
                path.rename(target)
                path.symlink_to(target)
                self.project(ok=False)
                path.unlink()
                target.rename(path)
        (self.meta / "config").write_bytes(b"#" * (1024**2 + 1))
        self.project(ok=False)
        self.assertFalse(self.db.exists())

    def test_sha256_repository_inert_metadata(self):
        self.repo = self.workspace / "sha256"
        self.repo.mkdir(mode=0o700)
        self.git("init", "-q", "-b", "main", "--object-format=sha256")
        self.meta = self.repo / ".git"
        tracked = self.repo / "tracked"
        tracked.write_text("initial")
        self.git("add", "tracked")
        self.git("-c", "user.name=Fixture", "-c", "user.email=user@example.invalid",
                 "commit", "-qm", "initial")
        tracked.write_text("dirty")
        before = {p: p.read_bytes() for p in self.repo.rglob("*") if p.is_file()}
        data = self.project()
        self.assertEqual(before, {p: p.read_bytes() for p in before})
        head = self.meta / "HEAD"
        ref = self.meta / "refs/heads/main"
        oid = ref.read_bytes()
        self.assertEqual(len(oid.strip()), 64)
        head.write_bytes(oid)
        self.assertEqual(self.project(), data)
        head.write_bytes(b"a" * 40 + b"\n")
        self.project(ok=False)
        head.write_bytes(oid)
        config = self.meta / "config"
        original = config.read_bytes()
        for suffix in (b"\n[extensions]\n unknowntype = yes\n",
                       b"\n[extensions]\n objectformat = sha256\n",
                       b"\n[core]\n repositoryformatversion = 0\n"):
            config.write_bytes(original + suffix)
            self.project(ok=False)
        config.write_bytes(original)
        self.assertEqual(self.project(), data)

    def test_import_paths(self):
        link = self.workspace / "link"
        link.symlink_to(self.repo)
        self.project(repo=link, ok=False)
        self.project(repo=self.repo / ".." / self.repo.name, ok=False)
        self.project(repo=self.root, ok=False)
        self.project(rev="stale", ok=False)
        self.project(repo=self.workspace, ok=False)
        self.meta.rename(self.workspace / "moved")
        self.meta.symlink_to(self.workspace / "moved")
        self.project(ok=False)
        self.meta.unlink()
        self.meta.write_text("gitdir: ../moved")
        self.project(ok=False)
        self.assertFalse(self.db.exists())

    def test_database_paths(self):
        original = self.db
        for self.db in [self.repo / "state" / "db", self.root / "outside",
                        self.workspace / ".." / "outside"]:
            self.project(ok=False)
            self.assertFalse(self.db.exists())
        self.assertFalse((self.repo / "state").exists())
        self.db = original
        self.db.parent.symlink_to(self.repo)
        self.project(ok=False)
        self.db.parent.unlink()
        self.db.parent.mkdir(mode=0o700)
        self.workspace.chmod(0o770)
        self.project(ok=False)
        self.assertFalse(self.db.exists())
        self.workspace.chmod(0o700)
        self.db.parent.chmod(0o770)
        self.project(ok=False)
        self.assertFalse(self.db.exists())
        self.db.parent.chmod(0o777)
        self.project(ok=False)
        self.db.parent.chmod(0o700)
        target = self.workspace / "target"
        target.write_bytes(b"SECRET")
        self.db.symlink_to(target)
        self.project(ok=False)
        self.db.unlink()
        self.project()
        before = self.db.read_bytes()
        hard = self.workspace / "alias"
        hard.hardlink_to(self.db)
        self.project(ok=False)
        hard.unlink()
        for suffix in ["-wal", "-shm", "-journal"]:
            sidecar = Path(str(self.db) + suffix)
            sidecar.symlink_to(target)
            self.project(ok=False)
            self.assertTrue(sidecar.is_symlink())
            sidecar.unlink()
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(target.read_bytes(), b"SECRET")

    def test_database_requires_private_parent(self):
        # A public-readable workspace can contain a private Core state directory,
        # but cannot itself serve as the database parent.
        self.workspace.chmod(0o755)
        original = self.db
        self.db = self.workspace / "gam.sqlite"
        self.project(ok=False)
        self.assertFalse(self.db.exists())
        self.db = original
        self.db.parent.mkdir(mode=0o700)
        self.db.parent.chmod(0o755)
        self.project(ok=False)
        self.assertFalse(self.db.exists())
        self.assertEqual(stat.S_IMODE(self.db.parent.stat().st_mode), 0o755)
        self.db.parent.chmod(0o700)
        self.project()
        before = self.db.read_bytes()
        self.db.parent.chmod(0o755)
        self.project(ok=False)
        self.assertEqual(self.db.read_bytes(), before)

    def test_reject_copied_or_unsafe_state(self):
        self.project()
        original = self.db
        self.db = self.workspace / "copy"
        shutil.copy(original, self.db)
        self.project(ok=False)
        self.assertEqual(self.db.read_bytes(), original.read_bytes())
        self.db = original
        self.db.chmod(0o644)
        self.project(ok=False)
        self.assertEqual(stat.S_IMODE(self.db.stat().st_mode), 0o644)

    def test_unrelated_wal_database_is_untouched(self):
        self.db.parent.mkdir(mode=0o700)
        con = sqlite3.connect(self.db)
        try:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("CREATE TABLE other (value)")
        finally:
            con.close()
        self.db.chmod(0o600)
        before = self.db.read_bytes()
        self.project(ok=False)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(list(self.db.parent.iterdir()), [self.db])

    def plan(self, *tasks, ok=True, **changes):
        header = dict(project_id=self.pid, requirement_revision=REV, acceptance_revision=REV)
        self.manifest.write_text(fields(header | changes) + "".join(
            "[[tasks]]\n" + fields(item) for item in tasks))
        return self.cli("apply-plan", self.manifest, ok=ok)

    def test_plan_atomicity_order_and_replay(self):
        self.pid = self.project()["project_id"]
        a = task("a", role="general-manager")
        b = task("b", dependency_ids=["a"], role="tester")
        c = task("c", parent_ids=["b"], role="project-manager",
                 deadline="2028-02-29T01:02:03.12+00:00")
        self.plan(a, b, task("c", budget=-1), ok=False)
        result = self.plan(c, b, a)
        self.assertEqual(result["project_id"], self.pid)
        self.assertEqual(result["tasks"], [c, b, a])
        self.assertEqual(result["graph"], {"c": [], "b": ["a"], "a": []})
        self.assertEqual(result["readiness"], {"c": True, "b": False, "a": True})
        before = self.db.read_bytes()
        self.plan(c, b, task("a", goal="changed"), ok=False)
        self.plan(a, task("z", dependency_ids=["absent"]), ok=False)
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(self.plan(c, b, a), result)
        with closing(sqlite3.connect(self.db)) as con:
            self.assertEqual(con.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertEqual(con.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_graph_and_project_scope(self):
        self.pid = self.project()["project_id"]
        self.plan(task("foreign"))
        self.repo = self.workspace / "second"
        self.repo.mkdir()
        self.git("init", "-q")
        self.pid = self.project()["project_id"]
        a = task("a")
        self.plan(a, a, ok=False)
        for edge in ["dependency_ids", "parent_ids"]:
            for refs in [["b"], ["a", "a"], ["foreign"]]:
                self.plan(a, task("b", **{edge: refs}), ok=False)
            for other in ["dependency_ids", "parent_ids"]:
                self.plan(task("a", **{edge: ["b"]}), task("b", **{other: ["a"]}), ok=False)
        self.plan(a)

    def test_task_ids_are_safe_canonical_components(self):
        self.pid = self.project()["project_id"]
        a = task("A_1")
        for invalid in ("../../other-project", "a/b", "a/refs/heads/evil",
                        "x\nnew-id", "a ", " a", "-first", "_first", ".", "é",
                        "", "x" * 65):
            with self.subTest(invalid=invalid):
                self.plan(task(invalid), ok=False)
                for edge in ("parent_ids", "dependency_ids"):
                    self.plan(a, task("b", **{edge: [invalid]}), ok=False)
        last = task("Z" * 64, parent_ids=["A_1"], dependency_ids=["A_1"])
        result = self.plan(a, last)
        self.assertEqual(result["tasks"], [a, last])

    def test_closed_plan(self):
        self.pid = self.project()["project_id"]
        self.plan(ok=False)
        a = task("a")
        for changes in [dict(acceptance_revision="old"), dict(project_id="unknown"),
                        dict(requirement_revision="old"), dict(authorized=True)]:
            self.plan(a, ok=False, **changes)
        missing = a.copy()
        del missing["tools"]
        self.plan(missing, ok=False)
        for key, value in [
            ("role", "admin"), ("role", "general_manager"), ("role", "project_manager"),
            ("goal", "  "), ("tools", [""]), ("required_context", 1),
            ("budget", True), ("budget", 2.5), ("priority", False), ("priority", -1),
            ("weight", True), ("weight", 0), ("deadline", "2027-02-29T00:00:00Z"),
            ("deadline", "2027-01-02 12:00:00Z"), ("deadline", "2027-01-02T00:00:00-05:00"),
            ("deadline", "2027-01-02T23:60:00Z"), ("deadline", "2027-01-02T00:00:00"),
            ("status", "accepted"), ("dispatch_allowed", True),
        ]:
            with self.subTest(key=key, value=value):
                self.plan(a | {key: value}, ok=False)
        for raw in ["inf", "nan", "1e999"]:
            self.manifest.write_text(self.manifest.read_text().split("[[tasks]]")[0]
                                     + "[[tasks]]\n" + fields(a).replace("1.25", raw))
            self.cli("apply-plan", self.manifest, ok=False)
        self.plan(a)
        for content in [b"#" * (1024**2 + 1) + b"\n" + self.manifest.read_bytes(),
                        b"[SECRET", b"\xff"]:
            self.manifest.write_bytes(content)
            self.cli("apply-plan", self.manifest, ok=False)

    def test_admission_never_dispatches(self):
        root = self.workspace / "evidence"
        root.mkdir()
        values = dict(requirement_id="V00-38", requirement_revision=REV,
                      acceptance_revision=REV, risk_id="P0-1", threat_model="risk.md",
                      independent_test="test.py", negative_cases=["missing file"],
                      restore_plan="restore.md", test_revision="test-v1", test_owner="tester")
        for name in ["risk.md", "test.py", "restore.md"]:
            (root / name).write_text("SECRET")

        def check(data, ok=False):
            self.manifest.write_text(fields(data))
            return self.cli("validate-admission", self.manifest, "--evidence-root", root, ok=ok)

        self.assertEqual(check(values, True)["status"], "validated")
        check(values | {"requirement_id": "FD-16"}, True)
        check(values | {"requirement_id": "V00-82"}, True)
        check(values | {"requirement_id": "FD-17"})
        check(values, True)
        link = self.workspace / "link"
        link.symlink_to(root)
        self.cli("validate-admission", self.manifest, "--evidence-root", link, ok=False)
        link.unlink()
        check(values, True)
        link.symlink_to(self.manifest)
        self.cli("validate-admission", link, "--evidence-root", root, ok=False)
        link.unlink()
        link.hardlink_to(self.manifest)
        self.cli("validate-admission", self.manifest, "--evidence-root", root, ok=False)
        link.unlink()
        for key in values:
            check({k: v for k, v in values.items() if k != key})
        for key, value in [
            ("negative_cases", []), ("negative_cases", [" "]), ("test_owner", "coder"),
            ("requirement_id", "V00-83"), ("requirement_revision", "old"),
            ("acceptance_revision", "old"), ("risk_id", ""), ("dispatch_allowed", True),
            ("threat_model", "../input.toml"), ("restore_plan", str(root / "risk.md")),
            ("independent_test", "missing"), ("status", "accepted"),
        ]:
            check(values | {key: value})
        risk = root / "risk.md"
        for data in [b"", b"x" * (1024**2 + 1)]:
            risk.write_bytes(data)
            check(values)
        risk.unlink()
        risk.symlink_to(root / "test.py")
        check(values)
        risk.unlink()
        risk.hardlink_to(root / "test.py")
        check(values)
        self.assertFalse(self.db.exists())
