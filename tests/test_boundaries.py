from __future__ import annotations

import ast
import json
import re
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize("operation", [
    "import app.communication.gateway",
    "import app.worker.runtime",
    "from app.worker.bub import BubCodingAgent",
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
    paths = [package] if package.is_file() else package.rglob("*.py")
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


_SERVER_ENTRYPOINTS = {"app.controler.api", "app.controler.runtime"}
_THREAD_MODULES = {"app.github.review_threads", "app.github.threads"}
_CODING_BACKENDS = {"app.worker.agy", "app.worker.amp", "app.worker.bub", "app.worker.codex"}


@pytest.mark.parametrize(("package", "forbidden"), [
    ("communication", {"app.controler", "app.worker", "app.persistence", "app.telemetry",
                       "psycopg", "githubkit", "fastapi", "starlette", "websockets", "bub"}),
    ("domain", {"app.contracts", "app.controler", "app.worker", "app.persistence",
                "app.telemetry", "psycopg", "githubkit", "fastapi"}),
    ("contracts", {"app.controler", "app.worker", "app.persistence",
                   "app.telemetry", "psycopg", "githubkit", "fastapi"}),
    ("persistence", {"app.controler", "app.worker", "githubkit"}),
    ("github", {"app.controler", "app.worker", "app.persistence", "psycopg"}),
    ("github/apps.py", {"app.github.repositories", "app.github.projects", "app.controler"}),
    ("github/repositories.py", {"app.github.issues", "app.github.pull_requests"} | _THREAD_MODULES),
    ("github/issues.py", {"app.github.pull_requests"} | _THREAD_MODULES),
    ("github/pull_requests.py", _THREAD_MODULES),
    ("controler", {"app.worker"}),
    ("worker", {"app.controler", "app.persistence", "app.github", "app.telemetry.metrics",
                "psycopg", "githubkit", "app.contracts.control"}),
    ("worker/execution", {"fastapi"} | _CODING_BACKENDS),
    ("worker/agy", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.agy"})),
    ("worker/amp", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.amp"})),
    ("worker/bub", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.bub"})),
    ("worker/codex", {"fastapi"} | (_CODING_BACKENDS - {"app.worker.codex"})),
    ("controler/workflow/lifecycle.py", {"app.controler.workflow.results", "app.controler.workflow.effects",
                                        "app.controler.workflow.service", "app.controler.workflow.tools"}),
    ("controler/workflow/initial_task_service.py", {"app.controler"}),
    ("controler/workflow/initial.py", {"app.controler"}),
    ("controler/workflow/preparation.py", {"app.controler"}),
    ("controler/workflow/plans.py", {"app.controler"}),
    ("controler/workflow/revisions.py", {"app.controler.workflow.coordinator",
                                        "app.controler.workflow.results", "app.controler.workflow.service"}),
    ("controler/workflow/archive.py", {"app.controler.workflow.coordinator",
                                      "app.controler.workflow.results", "app.controler.workflow.service"}),
    ("controler/workflow/effects.py", {"app.controler.workflow.tools"}),
    ("controler/events", _SERVER_ENTRYPOINTS | {"app.controler.workers", "app.controler.reconciliation"}),
    ("controler/workers", _SERVER_ENTRYPOINTS | {"app.controler.events", "app.controler.reconciliation"}),
    ("controler/reconciliation", _SERVER_ENTRYPOINTS | {"app.controler.events", "app.controler.workers"}),
    ("controler/workflow", _SERVER_ENTRYPOINTS | {
        "app.controler.events", "app.controler.workers", "app.controler.reconciliation",
    }),
    ("controler/review", _SERVER_ENTRYPOINTS | {
        "app.controler.events", "app.controler.workers", "app.controler.reconciliation", "app.controler.workflow",
    }),
])
def test_packages_keep_responsibility_boundaries(package: str, forbidden: set[str]) -> None:
    github_layer = package.startswith("github/")
    modules = imported_modules(Path("app") / package, include_types=github_layer)
    assert modules, f"No imports found in {package}; check the package path"
    if github_layer:
        # The public facade also re-exports the higher-level resources.
        assert "app.github" not in modules
    if package in {"controler/workflow/initial.py", "controler/workflow/initial_task_service.py"}:
        # Task preparation and result planning must stay independent of the job coordinator.
        leaves = {"app.controler.workflow.preparation", "app.controler.workflow.plans"}
        modules = {module for module in modules if not contains_forbidden({module}, leaves)}
    assert not contains_forbidden(modules, forbidden)


def test_only_isolated_bub_entrypoint_imports_the_sdk():
    # Importing the runner in a host process would load the SDK outside its isolated environment.
    imports_sdk = {
        path for path in Path("app").rglob("*.py")
        if contains_forbidden(imported_modules(path), {"bub", "app.worker.bub.__main__"})
    }
    assert imports_sdk == {Path("app/worker/bub/__main__.py")}


def test_flow_lifecycle_sql_writes_have_one_runtime_owner():
    # The delivery store shares the row but must never bypass the lifecycle ledger.
    writers = set()
    for path in Path("app").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                    and re.search(r"\b(?:UPDATE|INSERT\s+INTO)\s+flows\b", node.value,
                                  re.IGNORECASE)):
                if path == Path("app/persistence/deliveries.py"):
                    assignments = re.search(r"UPDATE flows SET (.+?) WHERE", node.value, re.IGNORECASE | re.DOTALL)
                    assert assignments and all(
                        part.strip().startswith("delivery_") for part in assignments[1].split(",")
                    ), node.value
                else:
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
