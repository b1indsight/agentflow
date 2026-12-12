"""Find completed Codex commands in local history.

Example: python scripts/identify_command_session.py 31910 ~/.codex/sessions
Each JSON line contains a matching command. Keep the output local as arguments
can contain private data. The same session number may occur in multiple threads.
"""

import argparse
import json
from collections.abc import Iterator
from pathlib import Path


def completed_commands(history: Path, session_id: str) -> Iterator[dict[str, object]]:
    """Match execution events by process ID, ignoring status snapshots and quoted prompts."""
    paths = history.rglob("rollout-*.jsonl") if history.is_dir() else [history]
    for path in paths:
        with path.open(encoding="utf-8") as lines:
            for number, line in enumerate(lines, 1):
                if session_id not in line or "CommandExecution" not in line:
                    continue
                record = json.loads(line)
                if record["type"] != "event_msg":
                    continue
                event = record["payload"]
                if event["type"] != "item_completed":
                    continue
                item = event["item"]
                if item["type"] != "CommandExecution" or str(item.get("process_id")) != session_id:
                    continue
                yield {
                    "file": str(path),
                    "line": number,
                    "timestamp": record["timestamp"],
                    "thread_id": event["thread_id"],
                    "cwd": item["cwd"],
                    "command": item["command"],
                    "status": item["status"],
                    "exit_code": item["exit_code"],
                }


def main() -> None:
    """Search a rollout file or directory without executing any recorded commands."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session_id", type=int)
    parser.add_argument("history", type=Path)
    args = parser.parse_args()
    found = False
    for match in completed_commands(args.history, str(args.session_id)):
        print(json.dumps(match, ensure_ascii=False))
        found = True
    if not found:
        parser.exit(1, "No completed command found in the supplied history.\n")


if __name__ == "__main__":
    main()
