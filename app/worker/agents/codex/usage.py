"""Read Codex account limits and cumulative session tokens from the latest complete events."""

import json
import os
from typing import BinaryIO

from pydantic import ValidationError

from app.contracts.protocol.execution import AgentUsage, TokenUsage, UsageWindow
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_file import MAX_LINE, MAX_SCAN, open_history_file


def read_usage(rollouts: CodexRollouts, session_id: str) -> AgentUsage | None:
    with rollouts.reader():
        path = rollouts.path(session_id)
        if path is None:
            return None
        with open_history_file(rollouts.root, path) as file:
            rollouts.read_metadata(file, session_id)
            return _latest_usage(file)


def _latest_usage(file: BinaryIO) -> AgentUsage | None:
    """Read only complete rows in a bounded tail of a verified rollout."""
    end = file.seek(0, os.SEEK_END)
    file.seek(max(0, end - MAX_SCAN))
    tail = file.read(MAX_SCAN)
    # Search backwards without allocating every row. Require both newline boundaries.
    tokens = None
    windows: list[UsageWindow] = []
    stop = tail.rfind(b"\n")
    while stop > 0:
        start = tail.rfind(b"\n", 0, stop)
        if start < 0:
            break
        begin, end = start + 1, stop
        stop = start
        if end - begin > MAX_LINE or tail.find(b'"token_count"', begin, end) < 0:
            continue
        raw = tail[begin:end]
        try:
            row = json.loads(raw)
            payload = row["payload"]
            if row["type"] != "event_msg" or payload["type"] != "token_count":
                continue
        except (ValueError, KeyError, TypeError, RecursionError):
            continue
        info = payload.get("info")
        if tokens is None and isinstance(info, dict):
            try:
                tokens = TokenUsage.model_validate(info.get("total_token_usage"), extra="ignore")
            except ValidationError:
                pass
        limits = payload.get("rate_limits")
        if not windows and isinstance(limits, dict) and limits.get("limit_id") in (None, "codex"):
            for name in ("primary", "secondary"):
                try:
                    windows.append(UsageWindow.model_validate(limits.get(name), extra="ignore"))
                except ValidationError:
                    continue
        if windows and tokens:
            break
    return AgentUsage(quota_group="codex", windows=windows, tokens=tokens) if windows or tokens else None
