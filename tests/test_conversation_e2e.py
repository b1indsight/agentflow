import asyncio
import json
import sqlite3
from contextlib import closing

import httpx
import pytest

from app.contracts.protocol.common import PROTOCOL_VERSION
from app.controler.http.api import create_app
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.persistence.database import required
from app.worker.agents.amp import AmpCodingAgent, AmpProcessResult
from tests.access import AccessIssuer
from tests.flow_fixtures import sql_exec
from tests.test_conversation_history import SESSION, import_attempt, message, rollout
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414 -- fixture re-export
from tests.test_workspace_dispatch import wait_until

OTHER_SESSION = "019eac3b-a60c-7a93-a442-3718f660fc8d"


async def resume_with_history(store, service, worker, flow, session, backend):
    """Archive an assigned Attempt with readable history, then resume the same Flow."""
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    attempt.codex_session_id = session
    store.attempts.update_attempt(attempt)
    await worker.workspaces.provision(flow.repo)
    slots = worker.workspaces.inventory()
    store.workers.worker_connected("worker-1", PROTOCOL_VERSION, "prior", workspace=slots[0].workspace,
                                   repo_workspace_limit=2, execution_limit=10, coding_agent=backend)
    for slot in slots:
        assert store.workers.report_workspace("worker-1", "prior", slot)
    assert JobSchedulingService(store.database).assign_job("worker-1", "prior", "prior")
    service.cancel(flow)
    return service.resume(flow, expected_attempt_id=attempt.id)


@pytest.mark.parametrize("backend,phase", [
    # Pausing the control plane is backend-independent. Exercise each history reader.
    ("codex", "preparation"), ("codex", "tool"), ("codex", "result"),
    ("amp", "slow_export"), ("agy", "worker"),
])
async def test_http_history_finishes_while_execution_is_paused(
    store, service, remote_flow, tmp_path, phase, monkeypatch, backend,
) -> None:
    flow, runtime, _github, worker, agent = remote_flow
    started, release = asyncio.Event(), asyncio.Event()
    blocked_phase = "worker" if phase == "slow_export" else phase

    def pause(target, method, selected):
        original = getattr(target, method)

        async def invoke(*args, **kwargs):
            coding_phase = (selected != "result" or store.jobs.get_job(args[0]).kind.value == "coding")
            if blocked_phase == selected and coding_phase:
                started.set()
                await release.wait()
            return await original(*args, **kwargs)

        monkeypatch.setattr(target, method, invoke)

    pause(runtime.coordinator, "initialize_execution", "preparation")
    pause(runtime.tools, "execute", "tool")
    pause(runtime.results, "_apply", "result")
    async def work_in_session(session_id, prompt, *, cwd, **kwargs):
        assert session_id == other_session
        return await agent.start(prompt, cwd, **kwargs)

    monkeypatch.setattr(agent, "resume", work_in_session)
    pause(agent, "resume", "worker")
    # Resolving the Markdown link requires another round trip over the same connection.
    attachment = tmp_path / "feedback.md"
    attachment.write_text("PR feedback")
    path = rollout(tmp_path / "codex", [
        message("user", f"[PR feedback]({attachment})"), message("assistant", "Fixed"),
    ])
    path.with_name(path.name.replace(SESSION, OTHER_SESSION)).write_text(
        json.dumps({"type": "session_meta", "payload": {"id": OTHER_SESSION}}) + "\n"
        + json.dumps(message("assistant", "Follow-up")) + "\n"
    )
    prefix = {"amp": "T-", "agy": "agy-", "codex": ""}[backend]
    session, other_session = prefix + SESSION, prefix + OTHER_SESSION
    if backend == "agy":
        monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path))
        for uuid, steps in [(SESSION, [("USER_INPUT", "PR feedback"), ("PLANNER_RESPONSE", "Fixed")]),
                            (OTHER_SESSION, [("PLANNER_RESPONSE", "Follow-up")])]:
            log = tmp_path / "brain" / uuid / ".system_generated/logs/transcript.jsonl"
            log.parent.mkdir(parents=True)
            log.write_text("".join(json.dumps({"type": kind, "content": text}) + "\n" for kind, text in steps))
    # Real persisted metadata keeps the history cursor stable while execution moves
    # through preparation, tool dispatch and terminal application.
    first_attempt = flow.required_attempt_id
    flow = await resume_with_history(store, service, worker, flow, session, backend)
    continuation = required(store.attempts.get_current_attempt(flow))
    continuation.codex_session_id, continuation.session_generation = other_session, 1
    store.attempts.update_attempt(continuation)
    if backend == "codex":
        from app.domain.models import WorkspaceBinding
        from app.worker.agents.history_store import HistoryStore
        binding = WorkspaceBinding(workspace="a" * 32, generation=1, repository=flow.repo, flow_id=flow.id)
        async def register_files(self, source):
            assert source == attachment
            return await worker.files.register_console(source, "codex")
        monkeypatch.setattr(HistoryStore, "register_files", register_files)
        await import_attempt(worker, path, first_attempt, binding=binding)
        await import_attempt(worker, path.with_name(path.name.replace(SESSION, OTHER_SESSION)), continuation.id,
                             binding=binding)
    finish = agent.finish

    async def finish_session(context):
        result = await finish(context)
        result.session_id = other_session
        return result

    monkeypatch.setattr(agent, "finish", finish_session)
    if backend == "amp":
        async def export(args, **kwargs):
            if args[:2] == ["threads", "archive"]:
                return AmpProcessResult(b"", b"", 0)
            if phase == "slow_export" and args[2] == session:
                # Scale time 1:50: a valid 15s export must outlast the old 10s broker budget.
                await asyncio.sleep(0.3)
            entries = ([("user", "PR feedback"), ("assistant", "Fixed")]
                       if args[2] == session else [("assistant", "Follow-up")])
            messages = [{"role": role, "protocolMessageID": f"M-{index}",
                         "content": [{"type": "text", "text": text}]}
                        for index, (role, text) in enumerate(entries)]
            kwargs["stream_stdout"](json.dumps({"id": args[2], "messages": messages}).encode())
            return AmpProcessResult(b"", b"", 0)

        monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    broker = runtime.conversations.broker
    broker.timeout = broker.timeout / 50 if phase == "slow_export" else 1
    issuer = AccessIssuer()
    await runtime.access.close()
    monkeypatch.setattr(runtime, "access", issuer.auth)
    app = create_app(runtime)
    app.state.runtime = runtime
    endpoint = f"/api/flows/{flow.id}/conversation"
    try:
        async with remote_connection(runtime, worker), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test", headers=issuer.headers(),
        ) as http:
            await asyncio.wait_for(started.wait(), 10)
            if phase == "tool":
                # Before any HTTP read, the controller pulls both Attempts on the busy connection.
                sql_exec(store, "UPDATE console_sync SET pending=(source='worker')")
                for attempt_id, text in [(first_attempt, "Fixed"), (continuation.id, "Follow-up")]:
                    sql_exec(store, "UPDATE console_sync SET next_at=now() WHERE source='worker'")
                    claim = runtime.console.store.claim()
                    assert claim and claim.source == "worker"
                    await runtime.console.handle(claim)
                    archive = runtime.settings.history_root / str(flow.id) / f"{attempt_id}.sqlite3"
                    assert archive.is_file()
                    with closing(sqlite3.connect(archive)) as db:
                        row = db.execute("SELECT item FROM history ORDER BY seq DESC LIMIT 1").fetchone()
                    assert json.loads(row[0])["content"]["text"] == text
            first = await http.get(endpoint, params={"limit": 1})
            assert first.status_code == 200, first.text
            assert not release.is_set()
            assert first.json()["items"][0]["role"] == "user"
            if backend == "codex":
                assert "[PR feedback](/api/files/" in first.json()["items"][0]["content"]["text"]
            assert first.json()["sessions"][0]["starts_at_beginning"]
            assert not first.json()["sessions"][0]["reached_end"]
            release.set()
            await wait_until(lambda: store.flows.get_flow(flow.id).state.value == "review")
            second = await http.get(endpoint, params={"cursor": first.json()["next_cursor"]})
            assert second.status_code == 200, second.text
            assert second.json()["items"][0]["content"]["text"] == "Fixed"
            assert second.json()["has_more"]
            # Flow continuation points to another session; this session is complete.
            assert not second.json()["sessions"][0]["starts_at_beginning"]
            assert second.json()["sessions"][0]["reached_end"]
            third = await http.get(endpoint, params={"cursor": second.json()["next_cursor"]})
            assert third.status_code == 200, third.text
            item = third.json()["items"][0]
            assert (item["attempt_id"], item["session_id"], item["session_generation"]) == (
                continuation.id, other_session, 1,
            )
            assert item["content"]["text"] == "Follow-up"
            assert not third.json()["has_more"]
            assert third.json()["sessions"][0]["starts_at_beginning"]
            assert third.json()["sessions"][0]["reached_end"]
            assert (await http.get(f"/api/flows/{flow.id + 1}/conversation")).status_code == 404
            assert not broker._inflight
            assert worker.executions[flow.id].state.load().terminal.result.session_id == other_session
    finally:
        release.set()
        await issuer.auth.close()
