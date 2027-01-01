from collections import deque

def validate_graph(tasks: list[dict]) -> tuple[dict[str, list[str]], dict[str, bool]]:
    ids = [task["task_id"] for task in tasks]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate task ID")
    known = set(ids)
    graph: dict[str, list[str]] = {}
    readiness: dict[str, bool] = {}
    arcs: dict[str, list[str]] = {tid: [] for tid in ids}
    indegree = {tid: 0 for tid in ids}
    for task in tasks:
        tid = task["task_id"]
        deps = task["dependency_ids"]
        parents = task["parent_ids"]
        if len(deps) != len(set(deps)): raise ValueError("duplicate dependency reference")
        if len(parents) != len(set(parents)): raise ValueError("duplicate parent reference")
        for ref in deps + parents:
            if ref == tid: raise ValueError("self reference")
            if ref not in known: raise ValueError("missing reference target")
        graph[tid] = list(deps)
        readiness[tid] = not deps
        for ref in deps + parents:
            arcs[tid].append(ref)
            indegree[ref] += 1
    queue = deque(tid for tid in ids if indegree[tid] == 0)
    seen = 0
    while queue:
        tid = queue.popleft()
        seen += 1
        for nxt in arcs[tid]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)
    if seen != len(ids):
        raise ValueError("cycle detected in task graph")
    return graph, readiness
