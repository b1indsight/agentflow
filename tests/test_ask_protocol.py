"""Single-turn Ask contracts and compatibility with persisted inference calls."""

import pytest
from pydantic import ValidationError

from app.contracts.protocol.ask import WorkspaceAskInput, WorkspaceAskOutput
from app.domain.ask import (
    AskError,
    AskInput,
    AskMessage,
    AskOutput,
    AskResponseError,
    StandaloneAskInput,
    StandaloneAskOutput,
)
from tests.flow_fixtures import PNG_IMAGE


def test_inference_v1_wire_shape_and_digest_are_stable():
    raw = ('{"version":1,"request_id":"11111111111111111111111111111111",'
           '"messages":[{"role":"user","content":"hello"}],"output_schema":null,'
           '"max_output_bytes":64000,"timeout_seconds":60.0}')
    task = StandaloneAskInput.model_validate_json(raw)
    assert task.model_dump_json() == raw
    assert task.digest == "b206d4e1e700c83989f3cfbc35c1553215111599fff4a89fb668d4b571120a82"
    assert AskInput.model_validate_json(raw).digest == task.digest
    result = StandaloneAskOutput(request_id=task.request_id, request_digest=task.digest,
                             text="hello", adapter_version="test/v1")
    result.validate_for(task)
    assert AskOutput.model_validate_json(result.model_dump_json()).parse_for(task) == "hello"
    with pytest.raises(AskError) as error:
        result.model_copy(update={"request_digest": "0" * 64}).validate_for(task)
    assert error.value.failure.code == "invalid_response"


def test_workspace_ask_correlates_images_and_accepts_non_naming_json():
    request = WorkspaceAskInput(
        messages=[AskMessage(role="user", content="Count")],
        images=[PNG_IMAGE], output_schema={"type": "object"},
    )
    output = WorkspaceAskOutput(
        request_id=request.request_id, request_digest=request.digest, text='{"count":2}',
        adapter_version="test/v1", session_id="session",
    )
    assert output.parse_for(WorkspaceAskInput.model_validate_json(request.model_dump_json())) == {"count": 2}
    with pytest.raises(AskResponseError, match="invalid_response"):
        output.parse_for(request.model_copy(update={"images": []}))
    with pytest.raises(ValidationError):
        StandaloneAskInput.model_validate(request.model_dump() | {"timeout_seconds": 60})
    with pytest.raises(ValidationError):
        StandaloneAskInput.model_validate(request.model_dump(exclude={"images"}))
    with pytest.raises(ValidationError):
        StandaloneAskOutput.model_validate(output.model_dump())


@pytest.mark.parametrize(("text", "reason"), [
    ("   ", "invalid_response"),
    ('{"x":1,"x":2}', "invalid_response"),
    ("NaN", "invalid_response"),
    ('"中文中文中文"', "output_limit"),
])
def test_ask_rejects_invalid_or_over_budget_json(text, reason):
    task = AskInput(messages=[AskMessage(role="user", content="Count")], output_schema={}, max_output_bytes=16)
    result = AskOutput(request_id=task.request_id, request_digest=task.digest,
                       text=text, adapter_version="test/v1")
    with pytest.raises(AskResponseError, match=reason):
        result.parse_for(task)


def test_ask_bounds_text_and_schema_independently_of_images():
    message = AskMessage(role="user", content="字" * 43_000)
    for request_type in (AskInput, StandaloneAskInput, WorkspaceAskInput):
        with pytest.raises(ValidationError, match="input exceeds byte limit"):
            request_type(messages=[message])
        with pytest.raises(ValidationError, match="external schema references"):
            request_type(messages=[AskMessage(role="user", content="Count")],
                         output_schema={"items": {"$ref": "https://example.org/schema"}})


def test_default_ask_survives_wire_roundtrip():
    task = AskInput(messages=[AskMessage(role="user", content="hello")])
    assert AskInput.model_validate_json(task.model_dump_json()).digest == task.digest
    output = AskOutput(request_id="f" * 32, request_digest=task.digest, text="hello", adapter_version="test/v1")
    with pytest.raises(AskResponseError, match="invalid_response"):
        output.parse_for(task)
