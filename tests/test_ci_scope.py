"""Exercise the CI path selector with real Git histories."""

import os
import subprocess
from pathlib import Path

import pytest
import yaml

from tests.test_vcs import _git, _git_fixture


@pytest.mark.parametrize(("paths", "expected"), [
    (["app/worker/workspace/workspace_diff.py", "tests/test_worker_workspaces.py"], "backend"),
    (["app/controler/web/App.tsx", "app/controler/web/a\nb.css"], "frontend"),
    (["app/controler/web/generate.py"], ""),
    (["app/controler/web/lib/types.pyi", "app/controler/web/App.tsx"], ""),
    (["app/worker/runtime.py", "app/controler/web/App.tsx"], ""),
    (["app/contracts/console.py"], ""),
    (["app/controler/http/console.py"], ""),
    ([".github/workflows/ci.yml"], ""),
    (["unknown"], ""),
    ([], ""),
    (None, ""),
])
def test_ci_scope(tmp_path, paths, expected):
    workflow = Path(__file__).parents[1] / ".github/workflows/ci.yml"
    jobs = yaml.safe_load(workflow.read_text())["jobs"]
    selector = next(step for step in jobs["scope"]["steps"] if step.get("id") == "paths")
    repo, _ = _git_fixture(tmp_path)
    base = _git("rev-parse", "HEAD", cwd=repo)
    for name in paths or []:
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("change")
    _git("add", ".", cwd=repo)
    _git("commit", "--allow-empty", "-m", "test PR", cwd=repo)
    output = tmp_path / "output"
    output.touch()
    subprocess.run(
        ["bash", "-e", "-c", selector["run"]], cwd=repo, check=True,
        env={**os.environ, "BASE": base, "HEAD_SHA": "HEAD" if paths is not None else "missing",
             "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(output)},
    )
    assert output.read_text().strip().removeprefix("only=") == expected
