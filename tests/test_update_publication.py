"""Bind native releases to verified fixed-repository publication attempts."""

from pathlib import Path

import httpx
import pytest

from app import releases
from app.worker import self_update


@pytest.mark.parametrize("fault", ["", "repository", "running", "event", "step", "head"])
def test_native_publication_requires_successful_main_push_and_exact_attempt(monkeypatch, fault):
    sha = "2" * 40
    run = {
        "id": 1,
        "run_attempt": 2,
        "head_sha": sha,
        "path": ".github/workflows/images.yml",
        "event": "push",
        "head_branch": "main",
        "status": "completed",
        "conclusion": "success",
        "repository": {"full_name": "b1indsight/agentflow"},
    }
    steps = [
        {"name": name, "conclusion": "success"}
        for name in (
            "Build serve candidate with attestations",
            "Build worker candidate with attestations",
            "Pull and verify exact candidate digests",
            "Tag verified manifests without rebuilding",
        )
    ]
    jobs = {
        "total_count": 1,
        "jobs": [{"name": "publish", "conclusion": "success", "steps": steps}],
    }
    head = {"object": {"sha": sha}}
    if fault == "repository":
        run["repository"] = {"full_name": "other/repository"}
    elif fault == "running":
        run["status"] = "in_progress"
    elif fault == "event":
        run["event"] = "pull_request"
    elif fault == "step":
        steps[-1]["conclusion"] = "skipped"
    elif fault == "head":
        head["object"]["sha"] = "3" * 40

    responses = {
        "actions/workflows/images.yml/runs?branch=main&event=push&status=success&per_page=1": {
            "workflow_runs": [run]
        },
        "actions/runs/1/attempts/2/jobs?per_page=100": jobs,
        "git/ref/heads/main": head,
    }
    requested = []

    def respond(request):
        path = str(request.url).removeprefix("https://api.github.com/repos/b1indsight/agentflow/")
        assert path in responses, f"unexpected release request: {path}"
        requested.append(path)
        return httpx.Response(200, json=responses[path])

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        monkeypatch.setattr(releases.httpx, "stream", client.stream)
        if fault:
            with pytest.raises(releases.ReleaseError):
                releases.latest_release()
        else:
            assert releases.latest_release() == sha
            # The list already contains the run; pin its attempt without fetching it again.
            assert requested == list(responses)


def test_fetch_github_json_enforces_size_limit_and_owned_caches_verified_parents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    oversized = b"x" * (releases.MAX_RESPONSE_BYTES + 1)

    def respond(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=oversized)

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        monkeypatch.setattr(releases.httpx, "stream", client.stream)
        with pytest.raises(releases.ReleaseError, match="size limit"):
            releases.fetch_github_json("git/ref/heads/main")
        with pytest.raises(self_update.UpdateError, match="size limit"):
            self_update._require_forward("1" * 40, "2" * 40)

    prefix = tmp_path / "venv"
    pkg = prefix / "lib/app"
    pkg.mkdir(parents=True)
    first = pkg / "a.py"
    second = pkg / "b.py"
    symlink_file = pkg / "escape.py"
    first.write_text("a = 1\n")
    second.write_text("b = 2\n")
    symlink_file.symlink_to(first)
    for item in (prefix, prefix / "lib", pkg):
        item.chmod(0o755)
    for item in (first, second):
        item.chmod(0o644)

    lstats: list[Path] = []
    original_lstat = Path.lstat

    def counting_lstat(path: Path):
        lstats.append(path)
        return original_lstat(path)

    monkeypatch.setattr(Path, "lstat", counting_lstat)
    verified: set[Path] = set()
    self_update._owned(first, prefix, verified=verified)
    self_update._owned(second, prefix, verified=verified)
    assert lstats.count(prefix) == 1
    assert lstats.count(pkg) == 1
    assert first in lstats and second in lstats

    with pytest.raises(self_update.UpdateError, match="writable, user-owned"):
        self_update._owned(symlink_file, prefix, verified=verified)
