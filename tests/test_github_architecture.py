"""Guard the dependency direction and single execution path of GitHub synchronization."""

import ast
from pathlib import Path


def test_github_service_boundaries():
    root = Path(__file__).resolve().parents[1] / "app"
    controller = root / "controler"
    for path in (root / "github").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            imports = ([node.module or ""] if isinstance(node, ast.ImportFrom)
                       else [alias.name for alias in node.names] if isinstance(node, ast.Import) else [])
            assert not any(name.startswith(("app.controler", "app.persistence", "app.domain")) for name in imports), path
    assert not (controller / "events/router.py").exists()
    for module, forbidden in {
        "events/webhooks.py": {"create_flow", "cancel", "on_closed", "on_merged", "ingest", "enqueue_job"},
        "reconciliation/scheduler.py": {"read_source", "read_pull_request", "queue_ci_revision", "apply_discussion"},
    }.items():
        tree = ast.parse((controller / module).read_text())
        calls = {getattr(node.func, "attr", getattr(node.func, "id", "")) for node in ast.walk(tree)
                 if isinstance(node, ast.Call)}
        assert not calls & forbidden
    for path in controller.rglob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            assert node.name not in {"EventRouter", "ResourceSync"}, path
            if node.name in {"ResourceService", "CIService", "FeedbackService", "PullRequestService"}:
                methods = {m.name for m in node.body if isinstance(m, (ast.FunctionDef, ast.AsyncFunctionDef))}
                assert not methods & {"run", "sweep", "poll"}, path
