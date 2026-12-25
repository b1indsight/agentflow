"""One-time conversions shared by SQLite upgrades and offline JSON import."""

from typing import Any

from pydantic import BaseModel, Field, TypeAdapter

from app.contracts.protocol.execution import ArchiveIdentity

_OBJECT = TypeAdapter(dict[str, Any])
_INVOCATIONS = TypeAdapter(list[dict[str, Any]])
_BOOLEAN = TypeAdapter(bool)
_GENERATION = TypeAdapter(int)


def workspace_name(data: object) -> dict[str, Any]:
    data = _OBJECT.validate_python(data)
    if "slot_id" in data:
        if "workspace" in data:
            raise ValueError("ambiguous workspace identity")
        data["workspace"] = data.pop("slot_id")
    return data


class _LegacyBinding(BaseModel, extra="forbid"):
    workspace: str
    repository: str
    generation: int = Field(gt=0)
    flow_id: int = Field(gt=0)


def normalize_slot(data: object) -> dict[str, Any]:
    slot = workspace_name(data)
    if "binding" in slot:
        if "flow_id" in slot:
            raise ValueError("ambiguous workspace binding")
        raw = slot.pop("binding")
        slot["flow_id"] = None
        if raw is not None:
            binding = _LegacyBinding.model_validate(workspace_name(raw))
            if (binding.workspace, binding.repository, binding.generation) != (
                slot.get("workspace"), slot.get("repository"), _GENERATION.validate_python(slot.get("generation")),
            ):
                raise ValueError("workspace binding does not match inventory")
            slot["flow_id"] = binding.flow_id
    return slot


def _archive_identity(archive: object) -> object:
    # Pre-v41 archives carried a repository identity. Keep the terminal receipt intact for digest checks.
    if isinstance(archive, dict) and "repo_identity" in archive:
        return {key: value for key, value in archive.items() if key != "repo_identity"}
    return archive


def validate_retirement(retire_after_ack: object, acknowledged: object, archive_task: object) -> None:
    """Check decoded retirement evidence before discarding even a tombstoned journal."""
    if not _BOOLEAN.validate_python(retire_after_ack):
        return
    if not _BOOLEAN.validate_python(acknowledged) or archive_task is None:
        raise ValueError("journal retirement has no acknowledged archive")
    ArchiveIdentity.model_validate(_archive_identity(archive_task))


def normalize_execution(data: object) -> dict[str, Any]:
    normalized = _OBJECT.validate_python(data)
    validate_retirement(
        normalized.pop("retire_after_ack", False), normalized.get("acknowledged", False), normalized.get("archive_task"),
    )
    normalized.pop("revision_phase", None)
    normalized.pop("fallback_consumed", None)
    normalized.pop("cleanup_verified", None)
    normalized["invocations"] = _INVOCATIONS.validate_python(normalized.get("invocations", []))
    for invocation in normalized["invocations"]:
        _BOOLEAN.validate_python(invocation.pop("after_push_expiry", False))
        if invocation.get("mode") == "fallback":
            invocation["mode"] = "start"
    if normalized.get("acknowledged") or normalized.get("state") in ("succeeded", "failed"):
        normalized["archive_task"] = _archive_identity(normalized.get("archive_task"))
    raw_workspace = normalized.get("workspace")
    if raw_workspace is not None:
        raw_workspace = workspace_name(raw_workspace)
        normalized["workspace"] = raw_workspace
    legacy_keys = {"selected_repository", "selected_workspace", "selected_generation"}
    if legacy_keys & normalized.keys():
        selected_repository = normalized.pop("selected_repository", None)
        selected_workspace = normalized.pop("selected_workspace", None)
        selected_generation = normalized.pop("selected_generation", None)
        if raw_workspace is not None and selected_repository is not None and (
            selected_repository != raw_workspace.get("repository")
        ):
            raise ValueError("workspace belongs to another selected repository")
        if selected_workspace is None and selected_generation is None:
            normalized.setdefault("workspace_bound", raw_workspace is not None)
            return normalized
        if selected_repository is None or selected_workspace is None or selected_generation is None:
            raise ValueError("incomplete selected workspace identity")
        if raw_workspace is not None:
            if (selected_workspace, selected_generation) != (
                raw_workspace.get("workspace"), raw_workspace.get("generation"),
            ):
                raise ValueError("workspace differs from the selected assignment target")
            normalized.setdefault("workspace_bound", True)
        else:
            normalized["workspace"] = {
                "workspace": selected_workspace,
                "repository": selected_repository,
                "generation": selected_generation,
                "flow_id": normalized.get("flow_id"),
            }
            normalized.setdefault("workspace_bound", False)
    return normalized
