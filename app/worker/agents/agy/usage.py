"""Collect cumulative Antigravity step counts and the last model's quota group."""

import asyncio
import json
import os
from datetime import datetime
from uuid import UUID

from app.contracts.protocol.execution import AgentUsage, TokenUsage, UsageWindow
from app.worker.agents.agy.transcript import open_transcript
from app.worker.agents.cli_process import run_cli_process
from app.worker.agents.history_file import MAX_LINE, MAX_SCAN
from app.worker.workspace.credentials import agent_environment


def _session(session_id: str) -> tuple[TokenUsage | None, str]:
    prefix, _, native = session_id.partition("-")
    if prefix != "agy" or str(UUID(native)) != native:
        return None, ""
    try:
        file, _ = open_transcript(native, prefer_compact=True)
    except FileNotFoundError:
        return None, ""
    model = ""
    inputs = cached = outputs = 0
    complete = True
    seen = False
    with file:
        size = os.fstat(file.fileno()).st_size
        if size > MAX_SCAN:
            # The tail identifies the model but cannot give a session total.
            file.seek(size - MAX_SCAN)
            file.readline(MAX_SCAN)
            complete = False
        for line in file.read(MAX_SCAN).splitlines(keepends=True):
            if len(line) > MAX_LINE or not line.endswith(b"\n"):
                complete = False
                continue
            try:
                row = json.loads(line)
            except (ValueError, RecursionError):
                complete = False
                continue
            if not isinstance(row, dict) or row.get("type") not in ("PLANNER_RESPONSE", "CHECKPOINT"):
                continue
            if isinstance(row.get("model"), str):
                model = row["model"]
            counts = [row.get(k) for k in ("input_tokens", "cache_read_tokens", "output_tokens")]
            if not all(type(n) is int and n >= 0 for n in counts):
                complete = False
                continue
            seen = True
            inputs += row["input_tokens"]
            cached += row["cache_read_tokens"]
            outputs += row["output_tokens"]
    if not complete or not seen:
        return None, model
    # Agy reports uncached input separately and does not break down reasoning.
    return TokenUsage(input_tokens=inputs + cached, cached_input_tokens=cached, output_tokens=outputs,
                      reasoning_output_tokens=None, total_tokens=inputs + cached + outputs), model


async def _windows(group: str) -> list[UsageWindow]:
    result = await run_cli_process(["agy", "usage", "--json"], cwd=None, env=agent_environment(backend="agy"),
                                   timeout=5, max_stdout=256 * 1024, max_stderr=16384)
    if result.exit_code or result.timed_out or result.overflow:
        return []
    groups = json.loads(result.stdout)["command"]["data"]["groups"]
    windows = {}
    for entry in groups:
        for bucket in entry["buckets"]:
            if not isinstance(bucket, dict):
                continue
            period = bucket.get("window")
            if not isinstance(period, str):
                continue
            minutes = {"5h": 300, "weekly": 10080}.get(period)
            remaining = bucket.get("remaining_fraction")
            if (not minutes or bucket.get("id") != f"{group}-{period}"
                    or not isinstance(remaining, (float, int)) or isinstance(remaining, bool)
                    or not 0 <= remaining <= 1):
                continue
            reset = bucket.get("reset_time")
            try:
                when = datetime.fromisoformat(reset) if reset else None
                if when and not when.tzinfo:
                    continue
                windows[minutes] = UsageWindow(
                    window_minutes=minutes, used_percent=round(100 * (1 - remaining), 1),
                    resets_at=int(when.timestamp()) if when else None,
                )
            except (ValueError, TypeError, OverflowError):
                continue
    return list(windows.values())


async def read_usage(session_id: str) -> AgentUsage | None:
    tokens, model = await asyncio.to_thread(_session, session_id)
    group = None
    if model.startswith(("gemini-", "orchestrator-")):
        group = "gemini"
    elif model.startswith(("claude-", "gpt-")):
        group = "3p"
    windows = []
    if group:
        try:
            windows = await _windows(group)
        except (OSError, ValueError, KeyError, TypeError, RecursionError):
            pass  # Account quota lookup is independent of the local session counters.
    if not tokens and not windows:
        return None
    return AgentUsage(quota_group="agy-gemini" if group == "gemini" else "agy-3p" if group else "agy",
                      windows=windows, tokens=tokens)
