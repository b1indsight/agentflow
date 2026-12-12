import json
from pathlib import Path

from scripts.identify_command_session import completed_commands


def test_completed_commands(tmp_path: Path) -> None:
    # Status messages can quote a session number, and different threads can reuse it.
    for thread in ("first", "second"):
        path = tmp_path / f"rollout-{thread}.jsonl"
        item = {
            "type": "CommandExecution",
            "process_id": "31910",
            "command": ["echo", thread],
            "cwd": "/work",
            "status": "failed",
            "exit_code": 1,
        }
        event = {"type": "item_completed", "thread_id": thread, "item": item}
        record = {"type": "event_msg", "timestamp": "2026-12-12T14:41:28Z", "payload": event}
        path.write_text(
            json.dumps({"type": "response_item", "payload": "CommandExecution running 31910"})
            + "\n"
            + json.dumps(record).replace("31910", "319100")
            + "\n"
            + json.dumps(record)
            + "\n"
        )

    matches = list(completed_commands(tmp_path, "31910"))
    assert len(matches) == 2
    assert {match["thread_id"]: match["command"] for match in matches} == {
        "first": ["echo", "first"],
        "second": ["echo", "second"],
    }
    assert all(match["line"] == 3 and match["exit_code"] == 1 for match in matches)
