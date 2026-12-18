"""Public wire contracts, independent of connection and application scheduling."""

import json
from collections.abc import Sequence

import pytest
from pydantic import JsonValue, ValidationError

from app.contracts.protocol.common import PROTOCOL_VERSION, call_header
from app.contracts.protocol.execution import (
    AcceptResultRequest,
    AskResult,
    AskTask,
    AssignmentArguments,
    CodingTaskResult,
    ExecuteRequest,
    ExecuteResult,
    Failed,
    WorkspaceInitResult,
    WorkspaceInitTask,
    accept_result_id,
    execution_call_id,
    terminal_digest,
    terminal_id,
)
from app.contracts.protocol.messages import (
    CancelJob,
    Register,
    Registered,
    parse_server_message,
    parse_worker_message,
)
from app.contracts.protocol.tools import FlowToolRequest
from app.contracts.protocol.workspace import FlowArchived
from app.domain.models import Job, JobKind, JobState


def test_execute_request_requires_a_claim_and_its_own_attempt() -> None:
    job = Job(id=42, flow_id=1, attempt_id=2, kind=JobKind.INITIAL, state=JobState.QUEUED)
    task = WorkspaceInitTask(flow_id=1, attempt_id=2, repo="owner/repo", base_branch="main")
    with pytest.raises(ValueError, match="claimed job"):
        ExecuteRequest.from_job(job, task)

    # A reopened Flow may have a task from the previous Attempt in memory.
    claimed = job.model_copy(update={
        "state": JobState.RUNNING, "assigned_worker_id": "worker", "assignment_token": "token",
        "workspace": "a" * 32, "generation": 1,
    })
    with pytest.raises(ValueError, match="different Attempt"):
        ExecuteRequest.from_job(claimed, task.model_copy(update={"attempt_id": 1}))


def test_coding_result_rejects_patch_content() -> None:
    # Reusing the live RPC payload here would write the whole patch into the job receipt.
    with pytest.raises(ValidationError, match="extra_forbidden"):
        CodingTaskResult.model_validate({
            "workspace_diff": {"added": 1, "deleted": 0, "modified": 0, "patch_base64": "K3gK"},
        })


def message(payload: Sequence[JsonValue], **fields: JsonValue) -> dict[str, JsonValue]:
    return {
        "protocol_version": PROTOCOL_VERSION,
        "message_id": "1" * 32,
        "connection_epoch": "epoch",
        "control": None,
        "ack": False,
        "ack_id": None,
        "payload": list(payload),
        **fields,
    }


def call(method: str, arguments: dict[str, JsonValue]) -> dict[str, JsonValue]:
    return {
        "type": "tool_call",
        "message_id": "a" * 32,
        "reply_to": None,
        "method": method,
        "arguments": arguments,
    }


def result(method: str, **outcome: JsonValue) -> dict[str, JsonValue]:
    return {
        "type": "tool_result",
        "message_id": "b" * 32,
        "reply_to": "a" * 32,
        "method": method,
        **outcome,
    }


IDENTITY: dict[str, JsonValue] = {"job_id": 5, "assignment_token": "assignment-1"}
LOCATION: dict[str, JsonValue] = {"workspace": "a" * 32, "generation": 1}
INVENTORY: list[JsonValue] = [{
    "workspace": "b" * 32, "generation": 1, "repository": None, "flow_id": None,
}]
FENCE: dict[str, JsonValue] = {**IDENTITY, "flow_id": 3, "request_id": "stop-1"}
TASK: dict[str, JsonValue] = {
    "kind": "coding",
    "flow_id": 3,
    "attempt_id": 7,
    "repo": "owner/repo",
    "issue_number": 1,
    "task_content": "test",
    "branch": "flow/3",
}
REVISION: dict[str, JsonValue] = {
    **TASK, "pr_number": 17, "purpose": "code", "previous_head_sha": "abc", "resume_session_id": "session",
}
FLOW: dict[str, JsonValue] = {
    **IDENTITY,
    "flow_id": 3,
    "attempt_id": 7,
    "call_id": "call-1",
    "arguments": {"title": "Fix it"},
    "vcs_backend": "git",
    "branch": "flow/3",
    "commit_sha": "abc",
    "remote_sha": "abc",
}
SESSION = "T-019eac3b-a60c-7a93-a442-3718f660fc8c"


@pytest.mark.parametrize("method", ["flow.create_flow", "flow.send_coding_command", "flow.fork_flow"])
def test_flow_command_preserves_flow_id_on_wire(method):
    for item in (result(method, flow_id=42, error=None), result(method, flow_id=None, error="rejected")):
        wire = json.loads(parse_server_message(json.dumps(message([item]))).model_dump_json())
        assert wire["payload"] == [item]


def test_only_ambiguous_fork_returns_candidates():
    candidates = [
        {"id": key, "role": "user", "kind": "message", "content": {"text": "CSV"}} for key in ("a", "b")
    ]
    item = result("flow.fork_flow", candidates=candidates)
    wire = json.loads(parse_server_message(json.dumps(message([item]))).model_dump_json())
    assert [entry["id"] for entry in wire["payload"][0]["candidates"]] == ["a", "b"]
    for invalid in (
        item | {"method": "flow.create_flow"}, item | {"method": "flow.send_coding_command"},
        item | {"flow_id": 42}, item | {"error": "rejected"}, item | {"candidates": candidates[:1]},
        result("flow.fork_flow"), result("flow.fork_flow", flow_id=42, error="rejected"),
    ):
        with pytest.raises(ValidationError):
            parse_server_message(json.dumps(message([invalid])))


@pytest.mark.parametrize("task", [TASK, REVISION])
def test_coding_agent_is_omitted_unless_selected(task):
    for fields in ({}, {"coding_agent": "amp"}):
        item = call("worker.execute", {**IDENTITY, **LOCATION, "flow_id": 3, "task": task | fields})
        wire = json.loads(parse_server_message(json.dumps(message([item]))).model_dump_json())
        output = wire["payload"][0]["arguments"]["task"]
        assert {key: output[key] for key in output if key == "coding_agent"} == fields


@pytest.mark.parametrize(
    ("direction", "item", "valid"),
    [
        ("server", call("worker.execute", {**IDENTITY, **LOCATION, "flow_id": 3, "task": TASK}), True),
        (
            "server",
            call("worker.execute", {
                **IDENTITY, **LOCATION, "flow_id": 3, "task": {**TASK, "issue_number": None},
            }),
            True,
        ),
        ("server", call("worker.execute", {**IDENTITY, **LOCATION, "flow_id": 3, "task": REVISION}), True),
        ("server", call("worker.execute", {**IDENTITY, **LOCATION, "flow_id": 3,
            "task": {**REVISION, "retry_status": "Interrupted"}}), False),
        ("server", call("worker.stop", FENCE), True),
        ("server", call("worker.history", {"session_id": SESSION, "cursor": "bad-cursor"}), True),
        ("server", call("worker.history", {"session_id": "https://ampcode.com/T-x"}), False),
        (
            "server",
            call(
                "worker.reject_recovery",
                {"job_id": 5, "reason": "stale", "register_message_id": "c" * 32},
            ),
            True,
        ),
        ("worker", call("server.execution_started", IDENTITY), True),
        ("worker", call("server.accept_result", {**IDENTITY, "result_id": "c" * 32}), True),
        ("worker", call("server.accept_stop", {**FENCE, "receipt_id": "c" * 32}), True),
        ("worker", call("flow.open_pr", FLOW), True),
        ("worker", result("worker.execute", **IDENTITY, error="failed"), True),
        (
            "worker",
            result(
                "worker.execute",
                **IDENTITY,
                result={
                    "session_id": None,
                    "last_message": "done",
                    "exit_code": 0,
                },
            ),
            True,
        ),
        ("worker", result("worker.stop", result={**FENCE, "execution_nonce": "execution-1"}), True),
        ("worker", result("worker.history", error="cursor_invalid"), True),
        ("server", result("server.accept_result", result={**IDENTITY, "state": "failed"}), True),
        ("server", result("server.accept_stop", result=FENCE), True),
        (
            "server",
            result(
                "flow.open_pr", call_id="call-1", error="bad request", error_kind="invalid_request"
            ),
            True,
        ),
        (
            "server",
            result(
                "flow.open_pr",
                call_id="call-1",
                result={"status": "prepared", "head_sha": "abc", "delivery_version": 1},
            ),
            True,
        ),
        (
            "server",
            result(
                "flow.open_pr",
                call_id="call-1",
                error="throttled",
                error_kind="rate_limited",
                retryable=True,
                retry_after="30",
            ),
            True,
        ),
    ],
)
def test_method_contract_round_trip_and_direction(
    direction: str, item: dict[str, JsonValue], valid: bool,
) -> None:
    parse, other = (
        (parse_server_message, parse_worker_message)
        if direction == "server"
        else (parse_worker_message, parse_server_message)
    )
    if not valid:
        with pytest.raises(ValidationError):
            parse(json.dumps(message([item])))
        return
    parsed = parse(json.dumps(message([item])))
    assert parse(parsed.model_dump_json()) == parsed
    assert parsed.payload[0].method == item["method"]
    with pytest.raises(ValidationError):
        other(parsed.model_dump_json())


def test_worker_execution_rejects_retired_archive_commands_and_results() -> None:
    archive: dict[str, JsonValue] = {
        "kind": "archive", "flow_id": 3, "attempt_id": 7, "repo": "owner/repo",
        "worker_id": "worker-1", "delivery_version": 2,
    }
    arguments: dict[str, JsonValue] = {**IDENTITY, **LOCATION, "flow_id": 3, "task": archive}
    with pytest.raises(ValidationError, match="archive"):
        ExecuteRequest.model_validate(call("worker.execute", arguments))
    receipt = {**archive, "cleanup": "released"}
    with pytest.raises(ValidationError, match="archive"):
        ExecuteResult.model_validate(result("worker.execute", **IDENTITY, result=receipt))


def test_assignment_secret_remains_wire_only_and_flow_identity_is_checked() -> None:
    arguments: dict[str, JsonValue] = {
        **IDENTITY,
        **LOCATION,
        "flow_id": 3,
        "task": TASK,
        "secret": {
            "token": "push-token",
            "repository": "owner/repo",
            "expires_at": "2026-09-05T01:00:00Z",
            "bot_login": "agentflow[bot]", "bot_user_id": 7654321,
        },
    }
    parsed = parse_server_message(json.dumps(message([call("worker.execute", arguments)])))
    item = parsed.payload[0]
    assert isinstance(item, ExecuteRequest) and item.arguments.secret is not None
    assert item.arguments.secret.token.get_secret_value() == "push-token"
    assert "push-token" not in repr(parsed)
    assert "push-token" not in item.arguments.secret.model_dump_json()
    assert "push-token" in parsed.model_dump_json()
    arguments["flow_id"] = 4
    with pytest.raises(ValidationError):
        parse_server_message(json.dumps(message([call("worker.execute", arguments)])))


@pytest.mark.parametrize("method", ["flow.future_tool", "worker.unknown", "custom"])
def test_unknown_flow_methods_keep_the_typed_error_path(method: str) -> None:
    parsed = parse_worker_message(json.dumps(message([call(method, FLOW)])))
    assert isinstance(parsed.payload[0], FlowToolRequest)
    assert parsed.payload[0].method == method
    # An unknown lifecycle shape must not enter the Flow fallback; known methods cannot either.
    for malformed in (call(method, IDENTITY), call("server.accept_result", FLOW)):
        with pytest.raises(ValidationError):
            parse_worker_message(json.dumps(message([malformed])))


@pytest.mark.parametrize(
    "key",
    ["protocol_version", "message_id", "connection_epoch", "ack", "ack_id", "control", "payload"],
)
def test_message_metadata_is_required_on_the_wire(key: str) -> None:
    data = message([call("server.execution_started", IDENTITY)])
    del data[key]
    with pytest.raises(ValidationError):
        parse_worker_message(json.dumps(data))


@pytest.mark.parametrize("key", ["type", "method", "message_id", "reply_to"])
def test_item_metadata_is_required_on_the_wire(key: str) -> None:
    item = call("server.execution_started", IDENTITY)
    del item[key]
    with pytest.raises(ValidationError):
        parse_worker_message(json.dumps(message([item])))


@pytest.mark.parametrize(
    "fields",
    [
        {"protocol_version": 15},
        {"protocol_version": 16},
        {"protocol_version": 17.0},
        {"protocol_version": 18},
        {"protocol_version": 19},
        {"protocol_version": 20},
        {"protocol_version": 21},
        {"protocol_version": 22},
        {"protocol_version": 23},
        {"protocol_version": 24},
        {"protocol_version": 52},
        {"message_id": "A" * 32},
        {"ack": 1},
        {"ack": "true"},
        {"ack": True},
        {"ack_id": "a" * 32},
        {"connection_epoch": None},
        {"connection_epoch": ""},
        {"connection_epoch": "x" * 65},
        {"unexpected": True},
    ],
)
def test_invalid_message_headers_are_rejected(fields: dict[str, JsonValue]) -> None:
    with pytest.raises(ValidationError):
        parse_worker_message(
            json.dumps(message([call("server.execution_started", IDENTITY)], **fields))
        )


def test_mixed_control_ack_and_business_have_independent_identities() -> None:
    terminal = Failed(job_id=5, assignment_token="assignment-1", error="executor exited 1")
    assert terminal_digest(terminal) == "de1197ba3227a82cb2efea4869ca1e26"
    other_assignment = terminal.model_copy(update={"job_id": 9, "assignment_token": "other"})
    assert terminal_digest(other_assignment) == terminal_digest(terminal)
    E, T = execution_call_id(5, "assignment-1"), terminal_id(terminal)
    A = accept_result_id(T)
    assert (E, T, A) == (
        "ee3eaa171e5652b8bff155694215e29b",
        "f923bcb707fd5c7badd5c2ead8bb0a72",
        "73ccd3b4d6f85aaf92c6bc967f5328be",
    )
    terminal_item = {
        **result("worker.execute", **IDENTITY, error=terminal.error),
        "message_id": T,
        "reply_to": E,
    }
    accept = {**call("server.accept_result", {**IDENTITY, "result_id": T}), "message_id": A}
    history = result("worker.history", error="history_unreadable")
    data = message(
        [terminal_item, accept, history], control="heartbeat", **IDENTITY, ack=True, ack_id="c" * 32
    )
    parsed = parse_worker_message(json.dumps(data))
    assert PROTOCOL_VERSION == 59
    assert isinstance(parsed.payload[0], ExecuteResult)
    assert parsed.payload[0].terminal() == terminal
    assert isinstance(parsed.payload[1], AcceptResultRequest)
    assert parsed.payload[2].method == "worker.history"
    assert parsed.ack_id == "c" * 32
    data["assignment_token"] = "other"
    with pytest.raises(ValidationError):
        parse_worker_message(json.dumps(data))
    data["payload"] = [history]
    assert parse_worker_message(json.dumps(data)).payload == [parsed.payload[2]]


def test_register_recovery_and_registered_decisions_are_control_fields() -> None:
    terminal = Failed(job_id=5, assignment_token="assignment-1", error="executor exited 1")

    T = terminal_id(terminal)
    accept = {
        **call("server.accept_result", {**IDENTITY, "result_id": T}),
        "message_id": accept_result_id(T),
    }
    data = message(
        [],
        control="register",
        connection_epoch=None,
        worker_id="w",
        coding_agent="codex",
        workspace="b" * 32,
        repo_workspace_limit=2,
        inventory=INVENTORY,
        inventory_complete=True,
        recoveries=[{**IDENTITY, "state": "failed", "result_digest": terminal_digest(terminal)}],
        inference=None,
    )
    parsed = parse_worker_message(json.dumps(data))
    assert isinstance(parsed, Register) and len(parsed.recoveries) == 1
    assert "archive_resume" not in parsed.model_dump_json()
    with pytest.raises(ValidationError, match="archive_resume"):
        Register.model_validate({**data, "recoveries": [{**IDENTITY, "state": "started", "archive_resume": True}]})
    assert parsed.allowed_coding_agents is None and "allowed_coding_agents" not in parsed.model_dump()
    assert parsed.payload == [] and parsed.inventory_complete
    empty = parse_worker_message(json.dumps({**data, "recoveries": []}))
    assert isinstance(empty, Register) and empty.recoveries == empty.payload == []
    for payload in ([accept], [call("flow.open_pr", FLOW)]):
        with pytest.raises(ValidationError):
            parse_worker_message(json.dumps({**data, "payload": payload}))
    for action, ack in (("resume", False), ("replay", False), (None, True)):
        registered = message(
            [], control="registered", heartbeat_interval=10,
            recoveries=[{"action": action, **IDENTITY}] if action is not None else [], ready=True,
            ack=ack, ack_id="c" * 32 if ack else None,
        )
        decision = parse_server_message(json.dumps(registered))
        assert isinstance(decision, Registered) and decision.ready
        assert decision.payload == [] and decision.ack is ack
        assert decision.ack_id == ("c" * 32 if ack else None)
        assert len(decision.recoveries) == (1 if action is not None else 0)
        if action is not None:
            assert decision.recoveries[0].action == action
        registered["payload"] = [call("worker.history", {"session_id": SESSION})]
        with pytest.raises(ValidationError):
            parse_server_message(json.dumps(registered))


def test_batch_static_validation_and_pure_ack_boundaries() -> None:
    ack = message([], ack=True, ack_id="c" * 32, connection_epoch=None)
    for parse in (parse_worker_message, parse_server_message):
        assert parse(json.dumps(ack)).payload == []
        with pytest.raises(ValidationError):
            parse(json.dumps(message([], connection_epoch=None)))
        with pytest.raises(ValidationError):
            parse(json.dumps({**ack, "connection_epoch": "epoch"}))
    item = call("server.execution_started", IDENTITY)
    for payload in (
        [item, item],
        [{**item, "reply_to": "d" * 32}],
        [result("worker.history", error="cursor_invalid", page={"session_id": SESSION})],
        [{**result("worker.execute", **IDENTITY, error="failure"), "reply_to": "b" * 32}],
    ):
        with pytest.raises(ValidationError):
            parse_worker_message(json.dumps(message(payload)))
    batch: list[JsonValue] = [{**item, "message_id": f"{i:032x}"} for i in range(32)]
    assert len(parse_worker_message(json.dumps(message(batch))).payload) == 32
    batch.append({**item, "message_id": "f" * 32})
    with pytest.raises(ValidationError):
        parse_worker_message(json.dumps(message(batch)))
    error = message(
        [], control="error", connection_epoch=None, code="version", detail="unsupported"
    )
    assert parse_server_message(json.dumps(error)).payload == []
    error["payload"] = [call("worker.history", {"session_id": SESSION})]
    with pytest.raises(ValidationError):
        parse_server_message(json.dumps(error))


def test_inference_fences_and_cancel_control_are_required_and_directional() -> None:
    task: dict[str, JsonValue] = {
        "request_id": "a" * 32,
        "messages": [{"role": "user", "content": "Answer from supplied facts"}],
    }
    request = {**call("worker.infer", task), **IDENTITY}
    response = result("worker.infer", **IDENTITY, failure={"code": "cancelled"})
    for parse, item in ((parse_server_message, request), (parse_worker_message, response)):
        assert parse(json.dumps(message([item]))).payload[0].method == "worker.infer"
        for key in IDENTITY:
            malformed = {name: value for name, value in item.items() if name != key}
            with pytest.raises(ValidationError):
                parse(json.dumps(message([malformed])))
    cancel = message([], control="cancel_job", **IDENTITY)
    assert isinstance(parse_server_message(json.dumps(cancel)), CancelJob)
    with pytest.raises(ValidationError):
        parse_worker_message(json.dumps(cancel))
    for fields in ({"payload": [request]}, {"connection_epoch": None}, {"job_id": 0},
                   {"assignment_token": ""}, {"flow_id": 3}):
        with pytest.raises(ValidationError):
            parse_server_message(json.dumps({**cancel, **fields}))


def test_infer_only_registration_cannot_claim_coding_recovery() -> None:
    data = message([], control="register", connection_epoch=None, worker_id="mini",
                   recoveries=[], inference={"adapter_version": "bub/0.4.1"},
                   coding_agent="amp",
                   workspace="b" * 32, repo_workspace_limit=2,
                   inventory=INVENTORY, inventory_complete=True)
    ordinary = parse_worker_message(json.dumps(data))
    assert isinstance(ordinary, Register) and ordinary.execute and ordinary.coding_agent == "amp"
    mini = parse_worker_message(json.dumps({**data, "execute": False, "coding_agent": None}))
    assert isinstance(mini, Register) and not mini.execute and mini.coding_agent is None
    native_infer = parse_worker_message(json.dumps({
        **data, "execute": False, "coding_agent": "agy", "allowed_coding_agents": ["agy", "codex"],
    }))
    assert (isinstance(native_infer, Register) and not native_infer.execute
            and native_infer.coding_agent == "agy" and native_infer.allowed_coding_agents == ["agy", "codex"])
    for value in (None, "claude-code", 1):
        with pytest.raises(ValidationError):
            parse_worker_message(json.dumps({**data, "coding_agent": value}))
    for fields in ({"recoveries": [{**IDENTITY, "state": "started"}]}, {"execute": "false"},
                   {"coding_agent": None, "allowed_coding_agents": ["codex"]},
                   {"coding_agent": "agy", "allowed_coding_agents": ["codex"]},
                   {"payload": [call("server.execution_started", IDENTITY)]}):
        with pytest.raises(ValidationError):
            parse_worker_message(json.dumps({**data, "execute": False, **fields}))


@pytest.mark.parametrize("flow,attempt", [(None, None), (1, None), (None, 2)])
def test_archive_notification_requires_complete_identity(flow, attempt):
    with pytest.raises(ValidationError):
        FlowArchived(**call_header(), method="worker.flow_archived",
                     flow_id=flow, attempt_id=attempt, session_id=None)


def test_ask_task_and_result_protocol_contracts() -> None:
    assert WorkspaceInitResult().model_dump(mode="json") == {"kind": "workspace_init"}
    ask_task = AskTask(
        flow_id=3, attempt_id=7, repo="owner/repo", issue_number=None,
        task_content="Migrate orders table", coding_agent="codex", need_naming=True,
    )
    assert AskTask.model_validate_json(ask_task.model_dump_json()) == ask_task
    ask_result = AskResult(title="Migrate orders", branch_slug="feat/migrate-orders", session_id="ask-1")
    assert AskResult.model_validate_json(ask_result.model_dump_json()) == ask_result
    assert AskResult().model_dump(mode="json") == {
        "kind": "ask", "title": None, "branch_slug": None, "session_id": None,
    }
    with pytest.raises(ValidationError, match="extra_forbidden"):
        AssignmentArguments.model_validate({
            **IDENTITY, "flow_id": 3, **LOCATION, "task": TASK, "utility_model": "fast",
        })
