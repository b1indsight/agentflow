"""Guard the shared Ask pipeline, including the v71 inbox boundary."""

import ast
import hashlib
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.contracts.protocol import execution
from app.contracts.protocol.common import StopArguments
from app.contracts.receipts import StoredInferenceResult, decode_result_inbox
from app.domain.ask import (
    AskFailure,
    AskMessage,
    StandaloneAskInput,
    StandaloneAskOutput,
)
from app.domain.models import Job
from app.persistence.jobs import JobStore
from app.worker.state.database import ExecutionStateError, save_execution, transaction
from app.worker.state.execution import ExecutionState


def test_ask_has_one_claim_and_execution_contract():
    assert "inference" not in Job.model_fields
    assert (
        execution.ExecuteRequest.model_fields["arguments"].annotation
        is execution.AssignmentArguments
    )
    assert execution.StopExecution.model_fields["arguments"].annotation is StopArguments
    assert JobStore.enqueue_ask.__annotations__["task"] in (execution.AskTask, "AskTask")
    retired = {
        "InferenceJob",
        "InferenceTask",
        "InferenceOutput",
        "InferenceFailure",
        "InferenceError",
        "StandaloneArguments",
        "StandaloneResult",
        "_ModelRun",
        "AskTerminal",
        "choose_inference_worker",
        "_freeze_call",
        "InferenceStore",
        "WorkspaceAsk",
    }
    for path in (Path(__file__).parents[1] / "app").rglob("*.py"):
        tree = ast.parse(path.read_text())
        definitions = {
            n.name
            for n in ast.walk(tree)
            if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        }
        assert not definitions & retired, path
        assert not any(
            isinstance(n, ast.arg) and n.arg in {"model_call", "standalone"} for n in ast.walk(tree)
        ), path


@pytest.mark.parametrize("succeeded", [True, False])
def test_v71_read_checks_digest_and_invocation_before_conversion(succeeded):
    task = StandaloneAskInput(messages=[AskMessage(role="user", content="test")])
    output = StandaloneAskOutput(
        request_id=task.request_id, request_digest=task.digest, text="ok", adapter_version="test"
    )
    raw = {
        "type": "tool_result",
        "method": "worker.infer",
        "message_id": "b" * 32,
        "job_id": 2,
        "assignment_token": "claim",
        "reply_to": task.request_id,
        "output": output.model_dump(mode="json") if succeeded else None,
        "failure": None if succeeded else AskFailure(code="cancelled").model_dump(mode="json"),
    }
    data = raw.copy()
    digest = hashlib.sha256(StoredInferenceResult.model_validate(data).model_dump_json().encode()).hexdigest()
    inbox = decode_result_inbox(
        data,
        job_id=2,
        assignment_token="claim",
        result_digest=digest,
        expected_reply_to=task.request_id,
    )
    assert inbox.terminal.type == ("succeeded" if succeeded else "failed")
    assert data == raw
    with pytest.raises(ValidationError):
        decode_result_inbox({**data, "method": "worker.execute"}, job_id=2, assignment_token="claim", result_digest=digest)
    interim = {k: v for k, v in raw.items() if k not in {"method", "message_id"}}
    interim["type"] = "ask"
    with pytest.raises(ValidationError):
        decode_result_inbox({"version": 1, "source": "worker", "terminal": interim},
                            job_id=2, assignment_token="claim", result_digest=execution.terminal_digest(interim))
    with pytest.raises(ValueError, match="invocation"):
        decode_result_inbox(
            data,
            job_id=2,
            assignment_token="claim",
            result_digest=digest,
            expected_reply_to="a" * 32,
        )
    with pytest.raises(ValueError, match="digest"):
        decode_result_inbox(data, job_id=2, assignment_token="claim", result_digest="bad")


def test_connection_local_claim_cannot_acquire_or_persist_workspace_authority(tmp_path):
    task = execution.AskTask(
        input=StandaloneAskInput(messages=[AskMessage(role="user", content="test")])
    )
    args = execution.AssignmentArguments(job_id=7, assignment_token="claim", task=task)
    with pytest.raises(ValidationError):
        execution.AssignmentArguments.model_validate(
            {**args.model_dump(), "workspace": "a" * 32, "generation": 1}
        )
    state = ExecutionState(tmp_path, None)
    record = state.record_received(args)
    assert state.record_started().state == "started"
    assert record.flow_id is None and not list(tmp_path.iterdir())
    with pytest.raises(ValueError, match="cannot be recovered"):
        record.recovery(executor_active=True)
    with (
        transaction(tmp_path, write=True) as db,
        pytest.raises(ExecutionStateError, match="cannot persist"),
    ):
        save_execution(db, record)
