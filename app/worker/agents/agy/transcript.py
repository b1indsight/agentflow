"""Resolve Antigravity native data and open a single local transcript."""

import os
from pathlib import Path
from typing import BinaryIO

from app.worker.agents.history_file import open_history_file


def data_directory() -> Path:
    gemini = Path(os.environ.get("ANTIGRAVITY_GEMINI_DIR") or Path.home() / ".gemini")
    return Path(os.environ.get("ANTIGRAVITY_APP_DATA_DIR") or gemini / "antigravity-cli")


def open_transcript(native_id: str, *, prefer_compact: bool) -> tuple[BinaryIO, bool]:
    root = data_directory()
    logs = root / "brain" / native_id / ".system_generated" / "logs"
    compact = logs / "transcript.jsonl"
    full = logs / "transcript_full.jsonl"
    try:
        return open_history_file(root, compact if prefer_compact else full), prefer_compact
    except FileNotFoundError:
        return open_history_file(root, full if prefer_compact else compact), not prefer_compact
