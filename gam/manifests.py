"""Closed declaration formats for plans and admission. All inputs are untrusted."""

from datetime import datetime
import math
from pathlib import Path
import re
import tomllib

from . import REVISION
from .graph import validate_graph
from .paths import checked, directory, read_file, require


ROLES = {"general-manager", "project-manager", "researcher", "tester", "coder",
         "reviewer", "assistant"}
REVISIONS = {"requirement_revision", "acceptance_revision"}
LISTS = {"parent_ids", "dependency_ids", "prohibited_changes", "tools", "required_context"}
TASK = LISTS | {"task_id", "goal", "priority", "deadline", "weight", "role", "budget"}
EVIDENCE = {"threat_model", "independent_test", "restore_plan"}
ADMISSION = REVISIONS | EVIDENCE | {"requirement_id", "risk_id", "negative_cases",
                                  "test_revision", "test_owner"}


def text(value):
    require(isinstance(value, str) and value.strip() and "\0" not in value)


def task_id(value):
    # IDs remain opaque, safe path/branch components throughout later milestones.
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", value))


def strings(values):
    require(isinstance(values, list))
    for value in values:
        text(value)


def load_manifest(workspace, value):
    data = tomllib.loads(read_file(checked(value, workspace)).decode("utf-8"))
    for key in REVISIONS:
        require(data[key] == REVISION)
    return data


def validate_task(task):
    require(isinstance(task, dict) and task.keys() == TASK)
    task_id(task["task_id"])
    text(task["goal"])
    require(task["role"] in ROLES)
    for key in LISTS:
        strings(task[key])
    for key in ("parent_ids", "dependency_ids"):
        for reference in task[key]:
            task_id(reference)
    for key in ("priority", "budget"):
        require(type(task[key]) is int and task[key] >= 0)
    weight = task["weight"]
    require(type(weight) in (int, float) and weight > 0 and math.isfinite(weight))
    deadline = task["deadline"]
    require(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                         r"(?:\.[0-9]+)?(?:Z|\+00:00)", deadline))
    datetime.fromisoformat(deadline)


def validate_plan(plan):
    require(plan.keys() == REVISIONS | {"project_id", "tasks"})
    text(plan["project_id"])
    tasks = plan["tasks"]
    require(isinstance(tasks, list) and tasks)
    for task in tasks:
        validate_task(task)
    graph, readiness = validate_graph(tasks)
    return {"project_id": plan["project_id"], "tasks": tasks,
            "graph": graph, "readiness": readiness}


def validate_admission(data, workspace, root):
    require(data.keys() == ADMISSION)
    require(re.fullmatch(r"V00-(?:0[1-9]|[1-7][0-9]|8[0-2])|FD-(?:0[1-9]|1[0-6])",
                         data["requirement_id"]))
    text(data["risk_id"])
    text(data["test_revision"])
    # This label is a declaration only. M2a must authenticate the tester.
    require(data["test_owner"] == "tester" and data["negative_cases"])
    strings(data["negative_cases"])
    root = directory(root, workspace)
    for key in EVIDENCE:
        name = data[key]
        text(name)
        require(not Path(name).is_absolute())
        path = checked(root / name, root)
        require(read_file(path).strip())
    return {"status": "validated", "dispatch_allowed": False}
