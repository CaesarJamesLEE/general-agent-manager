"""Offline M1 CLI. No user input or exception details in diagnostics."""

import argparse
import json
import sqlite3

from . import REVISION
from .manifests import load_manifest, validate_admission, validate_plan
from .paths import directory, require
from .repository import inspect_repo
from .state import state_path, store


class Parser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, allow_abbrev=False, add_help=False, **kwargs)

    def error(self, message):
        raise ValueError("invalid arguments")


def run():
    parser = Parser(prog="gam")
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--db", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    project = commands.add_parser("import-project")
    project.add_argument("repo")
    project.add_argument("--harness-revision", required=True)
    commands.add_parser("apply-plan").add_argument("manifest")
    admission = commands.add_parser("validate-admission")
    admission.add_argument("manifest")
    admission.add_argument("--evidence-root", required=True)

    args = parser.parse_args()
    workspace = directory(args.workspace)
    db = state_path(workspace, args.db)
    if args.command == "import-project":
        require(args.harness_revision == REVISION)
        repo = inspect_repo(workspace, args.repo)
        require(not db.is_relative_to(repo))
        return store(workspace, db, repo=repo)
    data = load_manifest(workspace, args.manifest)
    if args.command == "validate-admission":
        return validate_admission(data, workspace, args.evidence_root)
    result = validate_plan(data)
    store(workspace, db, plan=data)
    return result


def main():
    try:
        result = run()
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError, OSError, sqlite3.Error):
        print('{"dispatch_allowed":false,"error":"request rejected"}')
        return 1
    print(json.dumps(result, sort_keys=True, allow_nan=False, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
