from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import pytest


@pytest.mark.parametrize("operation", [
    "import app.communication.gateway",
    "import app.worker.runtime",
    "from app.worker.agents.bub import BubCodingAgent",
    "import app.cli",
    """
from pydantic import BaseModel
from app.github import Issue, ProjectConfig, PullRequest, RemoteRef, Repository, ReviewComment

class Document(BaseModel):
    repository: Repository
    issue: Issue
    pull_request: PullRequest
    remote_ref: RemoteRef
    comment: ReviewComment
    project: ProjectConfig

original = ('{"repository":{"full_name":"octo/repo"},"issue":{"number":7},'
            '"pull_request":{"number":17,"state":"open","head_branch":"topic",'
            '"head_sha":"abc","base_branch":"main"},'
            '"remote_ref":{"branch":"topic","sha":"abc"},'
            '"comment":{"github_id":1,"node_id":"C1","author":"alice","is_bot":false,'
            '"body":"Fix it","updated_at":"2026-09-07T00:00:00Z",'
            '"reply_to_id":null,"original_commit_id":null},'
            '"project":{"installation_id":42,"project_id":"P","status_field_id":"F",'
            '"options":{"todo":"T","in_progress":"W","in_review":"R","blocked":"B","done":"D"}}}')
assert Document.model_validate_json(original).model_dump_json() == original
""",
], ids=["gateway", "worker-startup", "bub-adapter", "cli-entrypoint", "resource-json-restoration"])
def test_worker_data_paths_do_not_load_control_plane_dependencies(operation: str) -> None:
    # Shared logging previously pulled SQL stores into worker startup transitively.
    # A fresh interpreter observes real imports without pytest's loaded modules.
    result = subprocess.run(
        [sys.executable, "-c",
         f"import json, sys\n{operation}\nprint(json.dumps(sorted(sys.modules)))"],
        check=True, capture_output=True, text=True,
    )
    modules = set(json.loads(result.stdout))
    # The public entry point includes binding types; restoring facts needs no SDK or authentication.
    forbidden = {"app.controler", "app.persistence", "psycopg", "githubkit", "bub"}
    if operation.startswith("import app.communication."):
        forbidden |= {"app.worker", "fastapi", "starlette", "websockets"}
    assert not contains_forbidden(modules, forbidden), sorted(
        module for module in modules if contains_forbidden({module}, forbidden)
    )


def imported_modules(package: Path, *, include_types: bool = False) -> set[str]:
    modules: set[str] = set()
    paths = [package] if package.is_file() else [
        path for path in package.rglob("*.py") if "node_modules" not in path.parts
    ]
    for path in paths:
        tree = ast.parse(path.read_text(), filename=str(path))
        # Configuration types can be referenced across packages without loading
        # those packages at runtime; retain the check on executable imports.
        for node in ast.walk(tree):
            if (not include_types and isinstance(node, ast.If) and isinstance(node.test, ast.Name)
                    and node.test.id == "TYPE_CHECKING"):
                node.body = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                modules.add(node.module)
                modules.update(f"{node.module}.{alias.name}" for alias in node.names)
    return modules


def contains_forbidden(modules: set[str], prefixes: set[str]) -> bool:
    return any(
        module == prefix or module.startswith(f"{prefix}.")
        for module in modules
        for prefix in prefixes
    )


_SERVER_ENTRYPOINTS = {"app.controler.http", "app.controler.runtime"}
_THREAD_MODULES = {"app.github.threads"}
_PROTOCOL_SUBS = {
    "app.contracts.protocol.execution",
    "app.contracts.protocol.tools",
    "app.contracts.protocol.inference",
    "app.contracts.protocol.workspace",
    "app.contracts.protocol.queries",
}
_CODING_BACKENDS = {
    "app.worker.agents.agy",
    "app.worker.agents.amp",
    "app.worker.agents.bub",
    "app.worker.agents.codex",
}


@pytest.mark.parametrize(("package", "forbidden"), [
    ("communication", {"app.controler", "app.worker", "app.persistence", "app.telemetry",
                       "psycopg", "githubkit", "fastapi", "starlette", "websockets", "bub"}),
    ("domain", {"app.contracts", "app.controler", "app.worker", "app.persistence",
                "app.telemetry", "psycopg", "githubkit", "fastapi"}),
    ("contracts", {"app.controler", "app.worker", "app.persistence",
                   "app.telemetry", "psycopg", "githubkit", "fastapi"}),
    ("contracts/protocol/__init__.py", {"app"}),
    ("contracts/protocol/common.py", _PROTOCOL_SUBS | {"app.contracts.protocol.messages"}),
    ("contracts/protocol/execution.py",
     (_PROTOCOL_SUBS - {"app.contracts.protocol.execution"}) | {"app.contracts.protocol.messages"}),
    ("contracts/protocol/tools.py",
     (_PROTOCOL_SUBS - {"app.contracts.protocol.tools"}) | {"app.contracts.protocol.messages"}),
    ("contracts/protocol/inference.py",
     (_PROTOCOL_SUBS - {"app.contracts.protocol.inference"}) | {"app.contracts.protocol.messages"}),
    ("contracts/protocol/workspace.py",
     (_PROTOCOL_SUBS - {"app.contracts.protocol.workspace"}) | {"app.contracts.protocol.messages"}),
    ("contracts/protocol/queries.py",
     (_PROTOCOL_SUBS - {"app.contracts.protocol.queries"}) | {"app.contracts.protocol.messages"}),
    ("persistence", {"app.controler", "app.worker", "githubkit"}),
    ("github", {"app.domain", "app.contracts", "app.communication", "app.controler",
                "app.worker", "app.persistence", "app.plugins", "app.telemetry", "psycopg"}),
    ("github/apps.py", {"app.github.repositories", "app.github.projects", "app.controler"}),
    ("github/repositories.py", {"app.github.issues", "app.github.pull_requests"} | _THREAD_MODULES),
    ("github/issues.py", {"app.github.pull_requests"} | _THREAD_MODULES),
    ("github/pull_requests.py", _THREAD_MODULES),
    ("controler/access.py", _SERVER_ENTRYPOINTS | {"app.worker"}),
    ("controler/config.py", {"app.worker", "fastapi"}),
    ("controler/tasks.py", {"app.worker", "fastapi"}),
    ("controler/http", {"app.worker"}),
    ("controler/console", _SERVER_ENTRYPOINTS | {
        "app.worker", "app.controler.events", "app.controler.reconciliation", "fastapi",
    }),
    ("controler/runtime.py", {
        "app.controler.http", "app.worker.agents", "app.worker.execution", "app.worker.state",
        "app.worker.transport", "app.worker.workspace", "app.worker.runtime", "fastapi",
    }),
    ("worker", {"app.controler", "app.persistence", "app.github", "app.telemetry.metrics",
                "psycopg", "githubkit", "app.contracts.control"}),
    ("worker/errors.py", {"app"}),
    ("worker/state", {"app.worker.workspace", "app.worker.agents", "app.worker.execution",
                      "app.worker.transport", "fastapi"}),
    ("worker/workspace", {"app.worker.agents", "app.worker.execution", "app.worker.transport",
                          "fastapi"}),
    ("worker/agents", {"app.worker.execution", "app.worker.transport", "fastapi"}),
    ("worker/agents/agy", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.agents.agy"})),
    ("worker/agents/amp", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.agents.amp"})),
    ("worker/agents/bub", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.agents.bub"})),
    ("worker/agents/codex", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.agents.codex"})),
    ("worker/execution", {"app.worker.transport"} | _CODING_BACKENDS),
    ("worker/transport", {"app.worker.agents"}),
    ("controler/workflow/lifecycle.py", {"app.controler.workflow.results", "app.controler.workflow.effects",
                                         "app.controler.workflow.service", "app.controler.workflow.tools"}),
    ("controler/workflow/attempts.py", {"app.controler"}),
    ("controler/workflow/initial.py", {"app.controler"}),
    ("controler/workflow/preparation.py", {"app.controler"}),
    ("controler/workflow/plans.py", {"app.controler"}),
    ("controler/workflow/revisions.py", {"app.controler.workflow.coordinator",
                                         "app.controler.workflow.results", "app.controler.workflow.service"}),
    ("controler/workflow/archive.py", {"app.controler.workflow.coordinator",
                                       "app.controler.workflow.results", "app.controler.workflow.service"}),
    ("controler/workflow/effects.py", {"app.controler.workflow.tools"}),
    ("controler/events", _SERVER_ENTRYPOINTS | {"app.worker", "app.controler.workers", "app.controler.reconciliation"}),
    ("controler/workers", _SERVER_ENTRYPOINTS | {"app.worker", "app.controler.events", "app.controler.reconciliation"}),
    ("controler/reconciliation", _SERVER_ENTRYPOINTS | {"app.worker", "app.controler.events", "app.controler.workers"}),
    ("controler/workflow", _SERVER_ENTRYPOINTS | {
        "app.worker", "app.controler.events", "app.controler.workers", "app.controler.reconciliation",
    }),
    ("controler/review", _SERVER_ENTRYPOINTS | {
        "app.worker", "app.controler.events", "app.controler.workers",
        "app.controler.reconciliation", "app.controler.workflow",
    }),
])
def test_packages_keep_responsibility_boundaries(package: str, forbidden: set[str]) -> None:
    github_layer = package.startswith("github/")
    modules = imported_modules(Path("app") / package, include_types=github_layer)
    if package not in {"worker/errors.py", "contracts/protocol/__init__.py"}:
        assert modules, f"No imports found in {package}; check the package path"
    if github_layer:
        # The public facade also re-exports the higher-level resources.
        assert "app.github" not in modules
    if package in {"controler/workflow/initial.py", "controler/workflow/attempts.py"}:
        # Task preparation and result planning must stay independent of the job coordinator.
        leaves = {"app.controler.workflow.preparation", "app.controler.workflow.plans"}
        modules = {module for module in modules if not contains_forbidden({module}, leaves)}
    assert not contains_forbidden(modules, forbidden), sorted(
        module for module in modules if contains_forbidden({module}, forbidden)
    )


def _runtime_import_graph() -> tuple[set[str], dict[str, set[str]]]:
    py_files = sorted(
        path for path in Path("app").rglob("*.py")
        if "node_modules" not in path.parts and "__pycache__" not in path.parts
    )

    def module_name(path: Path) -> str:
        parts = list(path.with_suffix("").parts)
        if parts[-1] == "__init__":
            parts = parts[:-1]
        return ".".join(parts)

    modules = {module_name(path): path for path in py_files}
    edges: dict[str, set[str]] = defaultdict(set)
    for mod, path in modules.items():
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if (isinstance(node, ast.If) and isinstance(node.test, ast.Name)
                    and node.test.id == "TYPE_CHECKING"):
                node.body = []
        for node in ast.walk(tree):
            targets: list[str] = []
            if isinstance(node, ast.Import):
                targets.extend(alias.name for alias in node.names if alias.name.startswith("app"))
            elif isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("app"):
                for alias in node.names:
                    candidate = f"{node.module}.{alias.name}"
                    targets.append(candidate if candidate in modules else node.module)
            for target in targets:
                if target in modules and target != mod:
                    edges[mod].add(target)
    return set(modules), edges


def test_runtime_module_graph_is_acyclic() -> None:
    modules, edges = _runtime_import_graph()
    index = 0
    stack: list[str] = []
    on_stack: set[str] = set()
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    cycles: list[list[str]] = []

    def strongconnect(node: str) -> None:
        nonlocal index
        indices[node] = lowlink[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for neighbor in edges.get(node, ()):
            if neighbor not in indices:
                strongconnect(neighbor)
                lowlink[node] = min(lowlink[node], lowlink[neighbor])
            elif neighbor in on_stack:
                lowlink[node] = min(lowlink[node], indices[neighbor])
        if lowlink[node] == indices[node]:
            component: list[str] = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break
            if len(component) > 1:
                cycles.append(sorted(component))

    for mod in sorted(modules):
        if mod not in indices:
            strongconnect(mod)
    assert not cycles, f"Runtime circular dependencies detected: {cycles}"


@pytest.mark.parametrize(("prefix", "depth"), [
    (None, 2),
    ("app.contracts.protocol.", 4),
    ("app.controler.", 3),
    ("app.worker.", 3),
])
def test_package_layers_have_no_bidirectional_runtime_edges(prefix: str | None, depth: int) -> None:
    _, edges = _runtime_import_graph()

    def bucket(name: str) -> str:
        parts = name.split(".")
        return ".".join(parts[:min(depth, len(parts))])

    package_edges: dict[str, set[str]] = defaultdict(set)
    for src, targets in edges.items():
        if prefix is not None and not src.startswith(prefix):
            continue
        src_bucket = bucket(src)
        for dst in targets:
            if prefix is not None and not dst.startswith(prefix):
                continue
            dst_bucket = bucket(dst)
            if src_bucket != dst_bucket:
                package_edges[src_bucket].add(dst_bucket)

    bidirectional = sorted({
        tuple(sorted((a, b)))
        for a, targets in package_edges.items()
        for b in targets
        if a in package_edges.get(b, set())
    })
    assert not bidirectional, f"Bidirectional package dependencies: {bidirectional}"


def test_only_isolated_bub_entrypoint_imports_the_sdk():
    # Importing the runner in a host process would load the SDK outside its isolated environment.
    imports_sdk = {
        path for path in Path("app").rglob("*.py")
        if "node_modules" not in path.parts
        and contains_forbidden(imported_modules(path), {"bub", "app.worker.agents.bub.__main__"})
    }
    assert imports_sdk == {Path("app/worker/agents/bub/__main__.py")}


def test_flow_lifecycle_sql_writes_have_one_runtime_owner():
    writers = set()
    for path in Path("app").rglob("*.py"):
        if "node_modules" in path.parts:
            continue
        if path.as_posix() == "app/persistence/schema.py":  # One-time schema upgrades run before scheduling.
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                    and re.search(r"\b(?:UPDATE|INSERT\s+INTO)\s+flows\b", node.value,
                                  re.IGNORECASE)):
                writers.add(path.as_posix())
    assert writers == {"app/persistence/flows.py"}


def test_persistence_stores_import_each_other_at_module_level():
    # Function-local imports can hide cycles between stores.
    deferred = set()
    for path in Path("app/persistence").glob("*.py"):
        for scope in ast.walk(ast.parse(path.read_text())):
            if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for node in ast.walk(scope):
                if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("app.persistence"):
                    deferred.add((path.name, node.module))
    assert not deferred
