"""Public wire contracts, independent of connection and application scheduling."""

import json
from collections.abc import Sequence

import pytest
from pydantic import JsonValue, ValidationError

from app.contracts.protocol import execution, messages
from app.contracts.protocol.common import PROTOCOL_VERSION, call_header, result_header
from app.contracts.protocol.tools import FlowToolRequest, FlowToolResponse, SendCodingCommand
from app.contracts.protocol.workspace import FlowArchived
from app.contracts.receipts import decode_result_inbox
from app.domain.models import Job, JobKind, JobState
from tests.wire import server_message, worker_message


@pytest.mark.parametrize("fields", [
    {"source": "user:alice"}, {"source_attempt_id": 1}, {"turn": {"source": "flow:123"}},
    *({"notify": [ref]} for ref in ("user:", "user:a b", "flow:0", "flow:01", "flow:9223372036854775808", "bot:x")),
])
def test_agent_cannot_supply_attribution_or_malformed_recipients(fields):
    with pytest.raises(ValidationError):
        SendCodingCommand(flow_id=42, instruction="Add tests", **fields)


def test_execute_request_requires_a_claim_and_its_own_attempt() -> None:
    job = Job(trace_id="1" * 32, id=42, flow_id=1, attempt_id=2, kind=JobKind.INITIAL, state=JobState.QUEUED)
    task = execution.WorkspaceInitTask(flow_id=1, attempt_id=2, repo="owner/repo", base_branch="main")
    with pytest.raises(ValueError, match="claimed job"):
        execution.ExecuteRequest.from_job(job, task)

    # A reopened Flow may have a task from the previous Attempt in memory.
    claimed = job.model_copy(update={
        "state": JobState.RUNNING, "assigned_worker_id": "worker", "assignment_token": "token",
        "workspace": "a" * 32, "generation": 1,
    })
    with pytest.raises(ValueError, match="different Attempt"):
        execution.ExecuteRequest.from_job(claimed, task.model_copy(update={"attempt_id": 1}))


def test_coding_result_rejects_patch_content() -> None:
    # Reusing the live RPC payload here would write the whole patch into the job receipt.
    with pytest.raises(ValidationError, match="extra_forbidden"):
        execution.CodingTaskResult.model_validate({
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
    if method == "worker.execute":
        arguments = {"trace_id": "1" * 32, **arguments}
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
    **TASK, "pr_number": 17, "purpose": "code", "previous_head_sha": "abc",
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
        wire = json.loads(messages.parse_server_message(json.dumps(message([item]))).model_dump_json())
        assert wire["payload"] == [item]


def test_only_ambiguous_fork_returns_candidates():
    candidates = [
        {"id": key, "role": "user", "kind": "message", "content": {"text": "CSV"}} for key in ("a", "b")
    ]
    item = result("flow.fork_flow", candidates=candidates)
    wire = json.loads(messages.parse_server_message(json.dumps(message([item]))).model_dump_json())
    assert [entry["id"] for entry in wire["payload"][0]["candidates"]] == ["a", "b"]
    for invalid in (
        item | {"method": "flow.create_flow"}, item | {"method": "flow.send_coding_command"},
        item | {"flow_id": 42}, item | {"error": "rejected"}, item | {"candidates": candidates[:1]},
        result("flow.fork_flow"), result("flow.fork_flow", flow_id=42, error="rejected"),
    ):
        with pytest.raises(ValidationError):
            messages.parse_server_message(json.dumps(message([invalid])))


@pytest.mark.parametrize("task", [TASK, REVISION])
def test_coding_agent_is_omitted_unless_selected(task):
    for fields in ({}, {"coding_agent": "amp"}):
        item = call("worker.execute", {**IDENTITY, **LOCATION, "flow_id": 3, "task": task | fields})
        wire = json.loads(messages.parse_server_message(json.dumps(message([item]))).model_dump_json())
        output = wire["payload"][0]["arguments"]["task"]
        assert {key: output[key] for key in output if key == "coding_agent"} == fields


def execute(task: dict[str, JsonValue]) -> dict[str, JsonValue]:
    return call("worker.execute", {**IDENTITY, **LOCATION, "flow_id": 3, "task": task})


@pytest.mark.parametrize("item", [
    execute({**REVISION, "retry_status": "Interrupted"}),
    call("worker.history", {"session_id": "https://ampcode.com/T-x"}),
])
def test_invalid_server_payload(item):
    with pytest.raises(ValidationError):
        messages.parse_server_message(json.dumps(message([item])))


SERVER_ITEMS = [
    execute(TASK),
    execute({**TASK, "issue_number": None}),
    execute(REVISION),
    call("worker.stop", FENCE),
    call("worker.history", {"attempt_id": 1, "cursor": "bad-cursor"}),
    call("worker.reject_recovery", {"job_id": 5, "reason": "stale", "register_message_id": "c" * 32}),
    result("server.accept_result", result={**IDENTITY, "state": "failed"}),
    result("server.accept_stop", result=FENCE),
    result("flow.open_pr", call_id="call-1", error="bad request", error_kind="invalid_request"),
    result("flow.open_pr", call_id="call-1",
           result={"status": "prepared", "head_sha": "abc", "delivery_version": 1}),
    result("flow.open_pr", call_id="call-1", error="throttled", error_kind="rate_limited",
           retryable=True, retry_after="30"),
]
WORKER_ITEMS = [
    call("server.execution_started", IDENTITY),
    call("server.accept_result", {**IDENTITY, "result_id": "c" * 32}),
    call("server.accept_stop", {**FENCE, "receipt_id": "c" * 32}),
    call("flow.open_pr", FLOW),
    result("worker.execute", **IDENTITY, error="failed"),
    result("worker.execute", **IDENTITY, result={"last_message": "done", "exit_code": 0}),
    result("worker.stop", result={**FENCE, "execution_nonce": "execution-1"}),
    result("worker.history", error="cursor_invalid"),
]


@pytest.mark.parametrize(("direction", "item"),
                         [("server", item) for item in SERVER_ITEMS] +
                         [("worker", item) for item in WORKER_ITEMS])
def test_method_contract_round_trip_and_direction(
    direction: str, item: dict[str, JsonValue],
) -> None:
    parse, other = (
        (messages.parse_server_message, messages.parse_worker_message)
        if direction == "server"
        else (messages.parse_worker_message, messages.parse_server_message)
    )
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
        execution.ExecuteRequest.model_validate(call("worker.execute", arguments))
    receipt = {**archive, "cleanup": "released"}
    with pytest.raises(ValidationError, match="archive"):
        execution.ExecuteResult.model_validate(result("worker.execute", **IDENTITY, result=receipt))


def test_flow_lookup_and_merge_have_disjoint_wire_types() -> None:
    # A v56 lookup on the write route must never reach the merge handler.
    lookup: dict[str, JsonValue] = {**call("flow.get_flow_info", IDENTITY), "query": {"flow_id": 2}}
    merge: dict[str, JsonValue] = {**call("flow.merge_pr", IDENTITY), "query": {"pr_number": 31, "expected_head_sha": "a" * 40}}
    for item in (lookup, merge):
        assert messages.parse_worker_message(json.dumps(message([item]))).payload[0].method == item["method"]
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message([lookup | {"method": "flow.merge_pr"}])))
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message([merge | {"method": "flow.get_flow_info"}])))
    info: JsonValue = {"flow_id": 2, "repo": "owner/repo", "branch": "fix", "base_branch": "feat", "pr_number": 31}
    with pytest.raises(ValidationError):
        messages.parse_server_message(json.dumps(message([result("flow.merge_pr", result=info)])))


def test_skill_sync_receipt_requires_newer_protocol_than_traceparent() -> None:
    receipt = result("worker.sync_skills", error=None)
    parsed = messages.parse_worker_message(json.dumps(message([receipt])))
    assert parsed.payload[0].method == "worker.sync_skills"
    # v75 supports traceparent but its Worker never acknowledges a skill refresh.
    with pytest.raises(ValidationError, match="protocol_version"):
        messages.parse_worker_message(json.dumps(message([receipt], protocol_version=75)))


def test_traceparent_is_item_local_and_never_part_of_terminal_identity():
    parents = [f"00-{i:032x}-{i:016x}-01" for i in (1, 2)]
    items = [{**execute(TASK), "message_id": f"{i:032x}", "traceparent": parent}
             for i, parent in enumerate(parents, start=2)]
    parsed = messages.parse_server_message(json.dumps(message(items)))
    assert [item.traceparent for item in parsed.payload] == parents
    assert parsed.payload[0].arguments == parsed.payload[1].arguments
    # v74 carries stable Flow IDs but does not support per-item traceparent.
    for version in (73, 74):
        with pytest.raises(ValidationError):
            messages.parse_server_message(json.dumps(message(items, protocol_version=version)))
    with pytest.raises(ValidationError):
        messages.parse_server_message(json.dumps(message([{**items[0], "baggage": "secret"}])))

    wire = result("worker.execute", **IDENTITY, error="failed")
    original = execution.ExecuteResult.model_validate(wire)
    for value in [*parents, "malformed", {"secret": "do not forward"}]:
        received = execution.ExecuteResult.model_validate({**wire, "traceparent": value})
        assert received.terminal() == original.terminal()
        assert received.message_id == original.message_id
        if value not in parents:
            assert "traceparent" not in received.model_dump()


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
    parsed = messages.parse_server_message(json.dumps(message([call("worker.execute", arguments)])))
    item = parsed.payload[0]
    assert isinstance(item, execution.ExecuteRequest) and isinstance(item.arguments, execution.AssignmentArguments)
    assert item.arguments.secret is not None
    assert item.arguments.secret.token.get_secret_value() == "push-token"
    assert "push-token" not in repr(parsed)
    assert "push-token" not in item.arguments.secret.model_dump_json()
    assert "push-token" in parsed.model_dump_json()
    for invalid in ("0" * 32, "F" * 32, "a" * 31, "a" * 32 + "\n"):
        with pytest.raises(ValidationError, match="trace_id"):
            execution.AssignmentArguments.model_validate({**arguments, "trace_id": invalid})
    arguments["flow_id"] = 4
    with pytest.raises(ValidationError):
        messages.parse_server_message(json.dumps(message([call("worker.execute", arguments)])))


@pytest.mark.parametrize("method", ["flow.future_tool", "worker.unknown", "custom"])
def test_unknown_flow_methods_keep_the_typed_error_path(method: str) -> None:
    parsed = messages.parse_worker_message(json.dumps(message([call(method, FLOW)])))
    assert isinstance(parsed.payload[0], FlowToolRequest)
    assert parsed.payload[0].method == method
    # An unknown lifecycle shape must not enter the Flow fallback; known methods cannot either.
    # Nested command and query aliases must also stay on their fixed decoders.
    for malformed in (
        call(method, IDENTITY), call("server.accept_result", FLOW),
        call("flow.send_coding_command", FLOW), call("flow.search_flows", FLOW),
    ):
        with pytest.raises(ValidationError):
            messages.parse_worker_message(json.dumps(message([malformed])))


@pytest.mark.parametrize(
    "key",
    ["protocol_version", "message_id", "connection_epoch", "ack", "ack_id", "control", "payload"],
)
def test_message_metadata_is_required_on_the_wire(key: str) -> None:
    data = message([call("server.execution_started", IDENTITY)])
    del data[key]
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(data))


@pytest.mark.parametrize("key", ["type", "method", "message_id", "reply_to"])
def test_item_metadata_is_required_on_the_wire(key: str) -> None:
    item = call("server.execution_started", IDENTITY)
    del item[key]
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message([item])))


@pytest.mark.parametrize(
    "fields",
    [
        *({"protocol_version": version} for version in [15, 16, 17.0, *range(18, 25), 52]),
        {"protocol_version": PROTOCOL_VERSION - 1},
        {"protocol_version": PROTOCOL_VERSION + 1},
        {"protocol_version": float(PROTOCOL_VERSION)},
        {"protocol_version": str(PROTOCOL_VERSION)},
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
        messages.parse_worker_message(
            json.dumps(message([call("server.execution_started", IDENTITY)], **fields))
        )


def test_mixed_control_ack_and_business_have_independent_identities() -> None:
    terminal = execution.Failed(job_id=5, assignment_token="assignment-1", error="executor exited 1")
    assert execution.terminal_digest(terminal) == "de1197ba3227a82cb2efea4869ca1e26"
    other_assignment = terminal.model_copy(update={"job_id": 9, "assignment_token": "other"})
    assert execution.terminal_digest(other_assignment) == execution.terminal_digest(terminal)
    E, T = execution.execution_call_id(5, "assignment-1"), execution.terminal_id(terminal)
    A = execution.accept_result_id(T)
    assert (E, T, A) == (
        "ee3eaa171e5652b8bff155694215e29b",
        "f923bcb707fd5c7badd5c2ead8bb0a72",
        "73ccd3b4d6f85aaf92c6bc967f5328be",
    )
    assert isinstance(terminal.error, str)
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
    parsed = messages.parse_worker_message(json.dumps(data))
    assert parsed.protocol_version == PROTOCOL_VERSION
    assert isinstance(parsed.payload[0], execution.ExecuteResult)
    assert parsed.payload[0].terminal() == terminal
    assert isinstance(parsed.payload[1], execution.AcceptResultRequest)
    assert parsed.payload[2].method == "worker.history"
    assert parsed.ack_id == "c" * 32
    data["assignment_token"] = "other"
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(data))
    data["payload"] = [history]
    assert messages.parse_worker_message(json.dumps(data)).payload == [parsed.payload[2]]


def test_register_recovery_and_registered_decisions_are_control_fields() -> None:
    terminal = execution.Failed(job_id=5, assignment_token="assignment-1", error="executor exited 1")

    T = execution.terminal_id(terminal)
    accept = {
        **call("server.accept_result", {**IDENTITY, "result_id": T}),
        "message_id": execution.accept_result_id(T),
    }
    data = message(
        [],
        control="register",
        connection_epoch=None,
        worker_id="w",
        coding_agent="codex",
        workspace="b" * 32,
        repo_workspace_limit=2, execution_limit=10,
        inventory=INVENTORY,
        inventory_complete=True,
        recoveries=[{**IDENTITY, "state": "failed", "result_digest": execution.terminal_digest(terminal)}],
        inference=None,
    )
    parsed = messages.parse_worker_message(json.dumps(data))
    assert isinstance(parsed, messages.Register) and len(parsed.recoveries) == 1
    assert parsed.execution_limit == 10
    for value in (0, -1, 1.5, "3", True):
        with pytest.raises(ValidationError, match="execution_limit"):
            messages.Register.model_validate({**data, "execution_limit": value})
    with pytest.raises(ValidationError, match="execution_limit"):
        messages.Register.model_validate({k: v for k, v in data.items() if k != "execution_limit"})
    assert "archive_resume" not in parsed.model_dump_json()
    with pytest.raises(ValidationError, match="archive_resume"):
        messages.Register.model_validate({**data, "recoveries": [{**IDENTITY, "state": "started", "archive_resume": True}]})
    assert parsed.allowed_coding_agents is None and "allowed_coding_agents" not in parsed.model_dump()
    assert parsed.payload == [] and parsed.inventory_complete
    empty = messages.parse_worker_message(json.dumps({**data, "recoveries": []}))
    assert isinstance(empty, messages.Register) and empty.recoveries == empty.payload == []
    for payload in ([accept], [call("flow.open_pr", FLOW)]):
        with pytest.raises(ValidationError):
            messages.parse_worker_message(json.dumps({**data, "payload": payload}))
    for action, ack in (("resume", False), ("replay", False), (None, True)):
        registered = message(
            [], control="registered", heartbeat_interval=10,
            recoveries=[{"action": action, **IDENTITY}] if action is not None else [], ready=True,
            ack=ack, ack_id="c" * 32 if ack else None,
        )
        decision = messages.parse_server_message(json.dumps(registered))
        assert isinstance(decision, messages.Registered) and decision.ready
        assert decision.payload == [] and decision.ack is ack
        assert decision.ack_id == ("c" * 32 if ack else None)
        assert len(decision.recoveries) == (1 if action is not None else 0)
        if action is not None:
            assert decision.recoveries[0].action == action
        registered["payload"] = [call("worker.history", {"attempt_id": 1})]
        with pytest.raises(ValidationError):
            messages.parse_server_message(json.dumps(registered))


def test_batch_static_validation_and_pure_ack_boundaries() -> None:
    ack = message([], ack=True, ack_id="c" * 32, connection_epoch=None)
    for parse in (messages.parse_worker_message, messages.parse_server_message):
        assert parse(json.dumps(ack)).payload == []
        with pytest.raises(ValidationError):
            parse(json.dumps(message([], connection_epoch=None)))
        with pytest.raises(ValidationError):
            parse(json.dumps({**ack, "connection_epoch": "epoch"}))
    item = call("server.execution_started", IDENTITY)
    for payload in (
        [item, item],
        [{**item, "reply_to": "d" * 32}],
        [result("worker.history", error="cursor_invalid", page={"attempt_id": 1})],
        [{**result("worker.execute", **IDENTITY, error="failure"), "reply_to": "b" * 32}],
    ):
        with pytest.raises(ValidationError):
            messages.parse_worker_message(json.dumps(message(payload)))
    batch: list[JsonValue] = [{**item, "message_id": f"{i:032x}"} for i in range(32)]
    assert len(messages.parse_worker_message(json.dumps(message(batch))).payload) == 32
    batch.append({**item, "message_id": "f" * 32})
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message(batch)))
    error = message(
        [], control="error", connection_epoch=None, code="version", detail="unsupported"
    )
    assert messages.parse_server_message(json.dumps(error)).payload == []
    error["payload"] = [call("worker.history", {"attempt_id": 1})]
    with pytest.raises(ValidationError):
        messages.parse_server_message(json.dumps(error))


def test_legacy_inference_receipt_is_not_a_runtime_or_wire_result() -> None:
    old = result("worker.infer", **IDENTITY, output=None, failure={"code": "cancelled", "retry_after_seconds": None})
    with pytest.raises(ValidationError):
        decode_result_inbox(old, job_id=5, assignment_token="assignment-1", result_digest="0" * 64)
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message([old])))
    with pytest.raises(ValidationError):
        messages.parse_server_message(json.dumps(message([], control="cancel_job", **IDENTITY)))


def test_inference_fences_and_stop_calls_are_required_and_directional() -> None:
    task: dict[str, JsonValue] = {
        "request_id": "a" * 32,
        "messages": [{"role": "user", "content": "Answer from supplied facts"}],
    }
    arguments: dict[str, JsonValue] = {**IDENTITY, "task": {"kind": "ask", "input": task}}
    request = call("worker.execute", arguments)
    response = result("worker.execute", **IDENTITY, error={"code": "cancelled"})
    stop = call("worker.stop", {**IDENTITY, "request_id": "stop-1"})
    for parse, item in ((messages.parse_server_message, request), (messages.parse_worker_message, response),
                        (messages.parse_server_message, stop)):
        assert parse(json.dumps(message([item]))).payload[0].method == item["method"]
        for key in IDENTITY:
            malformed = json.loads(json.dumps(item))
            del malformed.get("arguments", malformed)[key]
            with pytest.raises(ValidationError):
                parse(json.dumps(message([malformed])))
    with pytest.raises(ValidationError):
        messages.parse_worker_message(json.dumps(message([stop])))
    invalid_stops: list[dict[str, JsonValue]] = [
        {"request_id": "stop-1", "job_id": 0}, {"request_id": "stop-1", "assignment_token": ""},
        {}, {"request_id": ""}, {"flow_id": 3},
    ]
    for fields in invalid_stops:
        with pytest.raises(ValidationError):
            messages.parse_server_message(json.dumps(message([call("worker.stop", {
                **IDENTITY, **fields,
            })])))


def test_infer_only_registration_cannot_claim_coding_recovery() -> None:
    data = message([], control="register", connection_epoch=None, worker_id="mini",
                   recoveries=[], inference={"adapter_version": "bub/0.4.1"},
                   coding_agent="amp",
                   workspace="b" * 32, repo_workspace_limit=2, execution_limit=10,
                   inventory=INVENTORY, inventory_complete=True)
    ordinary = messages.parse_worker_message(json.dumps(data))
    assert isinstance(ordinary, messages.Register) and ordinary.execute and ordinary.coding_agent == "amp"
    mini = messages.parse_worker_message(json.dumps({**data, "execute": False, "coding_agent": None}))
    assert isinstance(mini, messages.Register) and not mini.execute and mini.coding_agent is None
    native_infer = messages.parse_worker_message(json.dumps({
        **data, "execute": False, "coding_agent": "agy", "allowed_coding_agents": ["agy", "codex"],
    }))
    assert (isinstance(native_infer, messages.Register) and not native_infer.execute
            and native_infer.coding_agent == "agy" and native_infer.allowed_coding_agents == ["agy", "codex"])
    for value in (None, "claude-code", 1):
        with pytest.raises(ValidationError):
            messages.parse_worker_message(json.dumps({**data, "coding_agent": value}))
    for fields in ({"recoveries": [{**IDENTITY, "state": "started"}]}, {"execute": "false"},
                   {"coding_agent": None, "allowed_coding_agents": ["codex"]},
                   {"coding_agent": "agy", "allowed_coding_agents": ["codex"]},
                   {"payload": [call("server.execution_started", IDENTITY)]}):
        with pytest.raises(ValidationError):
            messages.parse_worker_message(json.dumps({**data, "execute": False, **fields}))


@pytest.mark.parametrize("flow,attempt", [(None, None), (1, None), (None, 2)])
def test_archive_notification_requires_complete_identity(flow, attempt):
    with pytest.raises(ValidationError):
        FlowArchived(trace_id="1" * 32, **call_header(), method="worker.flow_archived",
                     flow_id=flow, attempt_id=attempt)


def test_ask_task_and_result_protocol_contracts() -> None:
    assert execution.WorkspaceInitResult().model_dump(mode="json") == {"kind": "workspace_init"}
    ask_task = execution.AskTask(
        flow_id=3, attempt_id=7, repo="owner/repo", coding_agent="codex",
        input=execution.PreparationInput(issue_number=None, task_content="Migrate orders table"),
    )
    assert execution.AskTask.model_validate_json(ask_task.model_dump_json()) == ask_task
    wire = ask_task.model_dump(mode="json")
    assert wire["input"] == {"issue_number": None, "task_content": "Migrate orders table", "need_naming": True}
    retried_ask = execution.AskTask(
        flow_id=3, attempt_id=7, repo="owner/repo", coding_agent="codex",
        input=execution.PreparationInput(
            issue_number=None, task_content="Migrate orders table", unavailable_branches=["feat/taken"],
        ),
    )
    assert execution.AskTask.model_validate_json(retried_ask.model_dump_json()) == retried_ask
    assert retried_ask.model_dump(mode="json")["input"]["unavailable_branches"] == ["feat/taken"]
    flat = wire.pop("input")
    with pytest.raises(ValidationError):
        execution.AskTask.model_validate({**wire, **flat})

    output = execution.PreparationOutput(title="Migrate orders", branch_slug="feat/migrate-orders")
    ask_result = execution.AskResult(output=output)
    assert execution.AskResult.model_validate_json(ask_result.model_dump_json()) == ask_result
    assert ask_result.model_dump(mode="json") == {"kind": "ask", "output": output.model_dump()}

    # The terminal union must reject flat Ask receipts even when all naming fields are valid.
    with pytest.raises(ValidationError):
        execution.Succeeded.model_validate({
            "type": "succeeded", "job_id": 1, "assignment_token": "a",
            "result": {"kind": "ask", **output.model_dump()},
        })
    with pytest.raises(ValidationError, match="extra_forbidden"):
        execution.AssignmentArguments.model_validate({
            **IDENTITY, "flow_id": 3, **LOCATION, "task": TASK, "utility_model": "fast",
        })


@pytest.mark.parametrize("receipt", [
    {"status": "prepared", "head_sha": "abc", "delivery_version": 2},
    {"status": "opened", "pr_number": 17, "url": "https://github.com/owner/repo/pull/17",
     "head_sha": "abc", "delivery_version": 2},
], ids=["prepared", "opened"])
def test_current_receipts_round_trip_through_tool_and_terminal_messages(receipt):
    response = FlowToolResponse.model_validate(
        {
            **result_header("1" * 32),
            "method": "flow.open_pr",
            "call_id": "open-pr",
            "result": receipt,
        }
    )
    assert response.model_dump(mode="json")["result"] == receipt
    assert messages.parse_server_message(
        server_message(response, epoch="epoch").model_dump_json()
    ).payload == [response]
    terminal = execution.Succeeded.model_validate(
        {
            "job_id": 1,
            "assignment_token": "token",
            "result": {
                "last_message": "done",
                "exit_code": 0,
                "delivery_receipt": receipt,
            },
        }
    )
    message = execution.ExecuteResult(
        **result_header(execution.execution_call_id(1, "token"), execution.terminal_id(terminal)),
        method="worker.execute",
        job_id=1,
        assignment_token="token",
        result=terminal.result,
    )
    restored = messages.parse_worker_message(worker_message(message, epoch="epoch").model_dump_json())
    assert restored.payload == [message]
    assert restored.payload[0].result.delivery_receipt == response.result


def test_legacy_codex_app_server_wire_messages_normalize_to_codex() -> None:
    from app.contracts.protocol.common import message_header
    from app.domain.ask import AskMessage, StandaloneAskInput

    reg = messages.parse_worker_message(json.dumps({
        **message_header(None), "control": "register", "payload": [],
        "worker_id": "w1", "workspace": "a" * 32, "repo_workspace_limit": 1, "execution_limit": 2,
        "coding_agent": "codex-app-server", "allowed_coding_agents": ["codex", "codex-app-server", "amp"],
        "inference": None, "inventory": [], "recoveries": [], "inventory_complete": True,
    }))
    assert isinstance(reg, messages.Register)
    assert reg.coding_agent == "codex"
    assert reg.allowed_coding_agents == ["codex", "amp"]

    coding = execution.CodingTask.model_validate({
        "flow_id": 1, "attempt_id": 2, "repo": "owner/repo", "issue_number": None,
        "branch": "flow/1", "task_content": "task", "base_branch": "main", "coding_agent": "codex-app-server",
    })
    assert coding.coding_agent == "codex"
    ask = execution.AskTask.model_validate({
        "flow_id": 1, "attempt_id": 2, "repo": "owner/repo",
        "input": {"issue_number": None, "task_content": "task"}, "coding_agent": "codex-app-server",
    })
    assert ask.coding_agent == "codex"
    task = StandaloneAskInput(messages=[AskMessage(role="user", content="hi")])
    infer = execution.ExecuteRequest.model_validate({
        **call_header(task.request_id), "method": "worker.execute", "arguments": {"trace_id": "1" * 32, "job_id": 3, "assignment_token": "tok",
        "task": {"kind": "ask", "coding_agent": "codex-app-server", "input": task.model_dump(mode="json")}},
    })
    assert isinstance(infer.arguments.task, execution.AskTask)
    assert infer.arguments.task.coding_agent == "codex"
