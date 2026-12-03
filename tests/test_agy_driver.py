"""Antigravity print-mode contract fixtures, runnable without the vendor binary."""

import base64
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from pydantic import SecretStr

from app.contracts.conversation import HistoryQuery
from app.contracts.protocol import PROTOCOL_VERSION
from app.domain.models import CodingExecutionContext, GitHubCapability, SessionUnavailable
from app.worker.agy import AgyAgent, _result
from app.worker.config import WorkerSettings
from app.worker.execution.cli_process import ProcessResult
from app.worker.runtime import WorkerRuntime
from tests.flow_fixtures import PNG_IMAGE

NATIVE_ID = "055a398f-db14-4c5f-abbb-1bf03f8120a7"


async def test_agy_worker_starts_and_resumes_in_checkout(tmp_path, monkeypatch):
    # The same native UUID can also name a Codex thread. Exercise both sides of the namespace.
    binary = tmp_path / "agy"
    binary.write_text(f"""#!{sys.executable}
import json, os, pathlib, sys
args = sys.argv[1:]
def arg(key):
    return args[args.index(key) + 1]
native = {NATIVE_ID!r}
assert arg('--output-format') == 'stream-json'
assert '--dangerously-skip-permissions' in args
assert json.loads(pathlib.Path(arg('--json-schema')).read_text())['type'] == 'object'
token = 'next' if '--conversation' in args else 'first'
if token == 'next':
    assert arg('--conversation') == native and '--model' not in args and '--effort' not in args
else:
    assert arg('--model') == 'gemini-4-neon' and arg('--effort') == 'high'
root = pathlib.Path(arg('--add-dir'))
config = json.loads((root / '.agents/mcp_config.json').read_text())
assert config['mcpServers']['flow'] == {{'serverUrl':'http://localhost/mcp','headers':{{'Authorization':'Bearer ' + token}}}}
assert not (pathlib.Path.cwd() / '.agents').exists()
assert arg('-p') == 'task'
pathlib.Path('config-location').write_text(str(root))
log = pathlib.Path(os.environ['ANTIGRAVITY_APP_DATA_DIR']) / 'brain' / native / '.system_generated/logs/transcript.jsonl'
log.parent.mkdir(parents=True, exist_ok=True)
with log.open('a') as transcript:
    for step, content in [('USER_INPUT', arg('-p')), ('PLANNER_RESPONSE', token)]:
        print(json.dumps({{'type':step,'content':content}}), file=transcript)
print(json.dumps({{'event':'init','conversation_id':native}}))
print(json.dumps({{'event':'step_update','step_update':{{'conversation_id':native}}}}))
print(json.dumps({{'event':'result','result':{{'conversation_id':native,'status':'SUCCESS',
    'structured_output':{{'done':True}},'response':'{{"done":true}}'}}}}))
""")
    binary.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path / "data"))
    runtime = WorkerRuntime(WorkerSettings(
        worker_id="test", serve_ws_url=None, worker_root=tmp_path, coding_agent="agy",
        trusted_host_execution=True, execution_isolation="dedicated-account",
    ))
    agent = runtime.coding_agent
    context = CodingExecutionContext(mcp_url="http://localhost/mcp", mcp_token=SecretStr("first"))
    result = await agent.start("task", tmp_path, output_schema={"type": "object"}, context=context,
                               model="gemini-4-neon", effort="high")
    assert result.exit_code == 0 and result.session_id == f"agy-{NATIVE_ID}"
    assert json.loads(result.last_message) == {"done": True}
    assert not Path((tmp_path / "config-location").read_text()).exists()
    revised = await agent.resume(
        result.session_id, "task", cwd=tmp_path, output_schema={"type": "object"}, model="changed", effort="low",
        context=CodingExecutionContext(mcp_url=context.mcp_url, mcp_token=SecretStr("next")),
    )
    assert revised.exit_code == 0 and revised.session_id == result.session_id
    history = await runtime.read_history(HistoryQuery(session_id=result.session_id))
    assert history.status == "available"
    assert [item.content.text for item in history.items] == ["task", "first", "task", "next"]


@pytest.mark.parametrize("case", ["wrong_session", "missing_result", "error", "extra", "no_schema_result", "exit"])
def test_agy_rejects_incomplete_or_mismatched_results(case):
    final = {"event": "result", "result": {"conversation_id": NATIVE_ID, "status": "SUCCESS",
                                          "response": "fallback", "structured_output": {"done": True}}}
    events = [{"event": "init", "conversation_id": NATIVE_ID}, final]
    if case == "wrong_session":
        final["result"]["conversation_id"] = str(uuid4())
    elif case == "missing_result":
        events.pop()
    elif case == "error":
        final["result"]["status"] = "ERROR"
    elif case == "extra":
        events.append(final)
    elif case == "no_schema_result":
        del final["result"]["structured_output"]
    output = "\n".join(map(json.dumps, events)).encode()
    result = _result(ProcessResult(output, b"", int(case == "exit")), f"agy-{NATIVE_ID}", schema=True, timeout=10)
    assert result.exit_code != 0 and result.last_message == ""


async def test_missing_agy_and_untrusted_host(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(RuntimeError, match="trusted-host"):
        await AgyAgent().start("task", tmp_path)
    failed = await AgyAgent(trusted_host=True).start("task", tmp_path)
    assert failed.failure_kind == "configuration" and "agy" in failed.failure_detail


async def test_failed_turn_keeps_confirmed_id_and_redacts_job_credentials(tmp_path, monkeypatch):
    # A tool may already have changed the worktree before the CLI writes a diagnostic.
    token = "job-secret"
    config_root = None

    async def fail(command, **_kwargs):
        nonlocal config_root
        config_root = Path(command[command.index("--add-dir") + 1])
        init = json.dumps({"event": "init", "conversation_id": NATIVE_ID}).encode()
        return ProcessResult(init + b"\n", f"rejected {token}".encode(), 1)

    monkeypatch.setattr("app.worker.agy.run_cli_process", fail)
    result = await AgyAgent(trusted_host=True).start(
        "task", tmp_path, context=CodingExecutionContext(mcp_url="http://localhost/mcp", mcp_token=SecretStr(token)),
    )
    assert result.exit_code == 1 and result.session_id == f"agy-{NATIVE_ID}"
    assert result.failure_detail == "rejected [REDACTED]"
    assert config_root is not None and not config_root.exists()


def test_existing_workers_can_register_agy_after_upgrade(store, postgresql_url):
    # Simulate a v3 installation from before agy, including an already registered worker.
    with psycopg.connect(postgresql_url) as conn:
        conn.execute("ALTER TABLE workers DROP CONSTRAINT workers_coding_agent_check,"
                     " ADD CHECK (coding_agent IN ('codex','amp'))")
    slot = uuid4().hex
    store.workers.worker_connected("test", PROTOCOL_VERSION, "before", workspace=slot,
                                   repo_workspace_limit=1, coding_agent="codex")
    store.init_db()
    store.init_db()
    worker = store.workers.worker_connected("test", PROTOCOL_VERSION, "after", workspace=slot,
                                            repo_workspace_limit=1, coding_agent="agy")
    assert worker.coding_agent == "agy"


@pytest.mark.parametrize("case", ["missing", "wrong_id", "executed", "initialized", "timeout", "overflow"])
def test_missing_session_fallback_requires_proof_of_no_execution(case):
    # Replaying a revision after a push would duplicate work. Agy 1.5.20 returns only this
    # zero-turn result (without init) when it rejects a saved conversation before execution.
    missing = f'conversation "{NATIVE_ID}" not found'
    result = {"conversation_id": str(uuid4()) if case == "wrong_id" else NATIVE_ID,
              "status": "ERROR", "error": missing, "num_turns": int(case == "executed")}
    stdout = json.dumps({"event": "result", "result": result}).encode()
    if case == "initialized":
        stdout = json.dumps({"event": "init", "conversation_id": NATIVE_ID}).encode() + b"\n" + stdout
    process = ProcessResult(stdout, f"error: {missing}".encode(), 1, case == "timeout", case == "overflow")
    if case == "missing":
        with pytest.raises(SessionUnavailable):
            _result(process, f"agy-{NATIVE_ID}", schema=False, timeout=10)
    else:
        failure = _result(process, f"agy-{NATIVE_ID}", schema=False, timeout=10)
        assert failure.exit_code != 0


async def test_task_images_and_git_capability_are_scoped_to_the_turn(tmp_path, monkeypatch):
    # An image and the bot's Git credentials travel through separate CLI channels.
    # Neither the image nor the credential wrapper should survive the job.
    monkeypatch.setenv("GH_TOKEN", "ambient")
    gh = tmp_path / "gh"
    gh.touch(mode=0o700)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ["PATH"])
    context = CodingExecutionContext(images=(PNG_IMAGE,), github=GitHubCapability(
        SecretStr("job-token"), "owner/repo", datetime.now(UTC) + timedelta(hours=1), "bot", 123,
    ))
    owned = []

    async def cli(command, *, env, cwd, **kwargs):
        image = Path(command[command.index("-p") + 1].splitlines()[-1])
        assert image.read_bytes() == base64.b64decode(PNG_IMAGE.split(",")[1])
        assert str(image.parent) in command and not image.is_relative_to(cwd)
        assert env["AGENTFLOW_PUSH_TOKEN"] == env["GH_TOKEN"] == "job-token"
        assert env["GH_REPO"] == "owner/repo" and "job-token" not in " ".join(command)
        wrapper = Path(env["PATH"].split(os.pathsep)[0]) / "gh"
        assert wrapper.is_file() and wrapper != gh
        owned.extend([image, wrapper])
        return ProcessResult(b"", b"rejected: job-token", 1)

    monkeypatch.setattr("app.worker.agy.run_cli_process", cli)
    result = await AgyAgent(trusted_host=True).start("Read image", tmp_path, context=context)
    assert result.failure_detail == "rejected: [REDACTED]"
    assert all(not path.exists() for path in owned)


async def test_agy_adds_linked_skill_dirs_on_start_and_resume(tmp_path, monkeypatch):
    first_skill = tmp_path / "skills/style"
    second_skill = tmp_path / "skills/database"
    first_skill.mkdir(parents=True)
    second_skill.mkdir(parents=True)
    seen: list[list[str]] = []

    async def cli(command, **_kwargs):
        add_dirs = [command[i + 1] for i, token in enumerate(command) if token == "--add-dir"]
        seen.append(add_dirs)
        events = [
            {"event": "init", "conversation_id": NATIVE_ID},
            {"event": "result", "result": {"conversation_id": NATIVE_ID, "status": "SUCCESS", "response": "ok"}},
        ]
        return ProcessResult("\n".join(map(json.dumps, events)).encode() + b"\n", b"", 0)

    monkeypatch.setattr("app.worker.agy.run_cli_process", cli)
    agent = AgyAgent(trusted_host=True)
    context = CodingExecutionContext(skill_dirs=(first_skill, second_skill, first_skill))
    started = await agent.start("task", tmp_path, context=context)
    resumed = await agent.resume(f"agy-{NATIVE_ID}", "next", cwd=tmp_path, context=context)
    plain = await agent.start("select", tmp_path, context=None)
    assert started.exit_code == resumed.exit_code == plain.exit_code == 0
    assert seen[0][1:] == [str(first_skill), str(second_skill)]
    assert seen[1][1:] == [str(first_skill), str(second_skill)]
    assert len(seen[2]) == 1


async def test_executor_passes_linked_skill_dirs_to_agy_on_initial_and_revision(tmp_path, monkeypatch):
    from contextlib import asynccontextmanager

    from app.contracts.protocol import RevisionTask
    from app.domain.delivery_models import PreparedDelivery
    from app.domain.models import RevisionCodingOutput, VcsKind
    from app.worker.execution.executor import InitialCodingOutput, WorkerExecutor
    from tests.test_vcs import _git, _git_fixture
    from tests.test_worker_executor import assigned_workspace, assignment_secret

    seed, _ = _git_fixture(tmp_path)
    target = tmp_path / "repos/owner/repo"
    target.parent.mkdir(parents=True)
    seed.rename(target)
    journal, pool = await assigned_workspace(tmp_path)
    snapshot = pool.inference_path / "skill-repositories" / ("a" * 40)
    for name in ("style", "database", "ui"):
        skill = snapshot / name
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: {name}\nalways_on: {str(name == 'style').lower()}\n---\n"
        )

    @asynccontextmanager
    async def acquire():
        yield snapshot

    monkeypatch.setattr(pool.skills, "acquire", acquire)
    add_dir_calls: list[list[str]] = []

    class Caller:
        async def search_flows(self, query):
            raise AssertionError("unexpected search")

        async def call_tool(self, name, arguments, *, call_id=None, vcs_outcome):
            return PreparedDelivery(head_sha=vcs_outcome.commit_sha, delivery_version=1)

    async def cli(command, *, cwd, **_kwargs):
        add_dirs = [command[i + 1] for i, token in enumerate(command) if token == "--add-dir"]
        add_dir_calls.append(add_dirs)
        if len(add_dir_calls) == 1:
            output = {"skills": ["database"]}
        elif len(add_dir_calls) == 2:
            _git("checkout", "-b", journal.assignment.task.branch, cwd=cwd)
            (cwd / "note.txt").write_text("initial\n")
            _git("add", "note.txt", cwd=cwd)
            _git("commit", "-m", "initial", cwd=cwd)
            _git("push", "origin", journal.assignment.task.branch, cwd=cwd)
            mcp = json.loads((Path(add_dirs[0]) / ".agents/mcp_config.json").read_text())["mcpServers"]["flow"]
            import httpx

            async with httpx.AsyncClient(trust_env=False) as client:
                response = await client.post(mcp["serverUrl"], headers=mcp["headers"], json={
                    "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": {"name": "open_pr", "arguments": {"title": "T", "body": "B"}},
                })
                assert response.json()["result"]["structuredContent"]["status"] == "prepared"
            output = InitialCodingOutput(summary="done", vcs_backend_used=VcsKind.GIT).model_dump()
        else:
            (cwd / "note.txt").write_text("revised\n")
            _git("commit", "-am", "revised", cwd=cwd)
            _git("push", "origin", journal.assignment.task.branch, cwd=cwd)
            output = RevisionCodingOutput(
                summary="revised", vcs_backend_used=VcsKind.GIT,
                addressed=[], deferred=[], needs_clarification=[],
            ).model_dump()
        events = [
            {"event": "init", "conversation_id": NATIVE_ID},
            {"event": "result", "result": {
                "conversation_id": NATIVE_ID, "status": "SUCCESS",
                "structured_output": output, "response": json.dumps(output),
            }},
        ]
        return ProcessResult("\n".join(map(json.dumps, events)).encode() + b"\n", b"", 0)

    monkeypatch.setattr("app.worker.agy.run_cli_process", cli)
    executor = WorkerExecutor(tmp_path, AgyAgent(trusted_host=True), worker_id=pool.worker_id,
                              state=journal, workspaces=pool)
    task = journal.assignment.task
    first = await executor.execute(task, assignment_secret(), tool_caller=Caller())
    assert first.exit_code == 0, first.failure_detail

    revision = RevisionTask(
        flow_id=task.flow_id, attempt_id=task.attempt_id, batch_id=1, repo=task.repo,
        branch=task.branch, repo_identity=task.repo_identity, base_branch=task.base_branch,
        pr_number=1, expected_head_sha=first.commit_sha, previous_head_sha=first.commit_sha,
        session_id=first.session_id, session_generation=0, task_content=task.task_content,
        previous_summary="done", feedback=[], instruction="Revise.",
    )
    second = await executor.execute(revision, assignment_secret(), tool_caller=Caller())
    assert second.exit_code == 0, second.failure_detail

    expected = [str((snapshot / "style").resolve()), str((snapshot / "database").resolve())]
    assert len(add_dir_calls) == 3
    assert len(add_dir_calls[0]) == 1  # Skill selector receives no workspace skill --add-dir.
    assert add_dir_calls[1][1:] == expected
    assert add_dir_calls[2][1:] == expected
