"""Portable, ordered JSONL snapshots and offline comparison. No controller dependencies."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from hashlib import sha256
from pathlib import Path
from typing import Annotated, Any, BinaryIO, Literal, NamedTuple

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt

from app.snapshot_rows import ENTITIES, Flow, Row, Timestamp

_SCOPE = list(ENTITIES)
Digest = Annotated[str, Field(pattern="^[0-9a-f]{64}$")]


class Header(BaseModel):
    """Only persisted controller observations have a common transaction boundary."""

    model_config = ConfigDict(strict=True, extra="forbid")
    type: Literal["header"] = "header"
    format_version: int = 1
    source: Literal["agentflow.controller"] = "agentflow.controller"
    deployment: Digest
    scope: list[str] = _SCOPE
    captured_at: Timestamp
    worker_local: Literal["unknown"] = "unknown"
    github_live: Literal["unknown"] = "unknown"


class _Footer(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    type: Literal["footer"]
    counts: dict[str, NonNegativeInt]
    sha256: Digest


class _Record(NamedTuple):
    entity: str
    data: dict[str, Any]

    @property
    def order(self) -> tuple[int, tuple[int | str, ...]]:
        return _SCOPE.index(self.entity), tuple(self.data[k] for k in ENTITIES[self.entity].key)


class _Integrity:
    """Enforce the same ordering and completeness rules while writing and reading."""

    def __init__(self, header: bytes) -> None:
        self.digest = sha256(header)
        self.counts = dict.fromkeys(_SCOPE, 0)
        self.previous: tuple[int, tuple[int | str, ...]] | None = None

    def record(self, entity: str, row: Row) -> _Record:
        if isinstance(row, Flow) and row.fact_version is not None and (
            row.activity_version is None or row.fact_version > row.activity_version
        ):
            raise ValueError("fact beyond activity head")
        record = _Record(entity, row.model_dump(mode="json"))
        order = record.order
        if self.previous is not None and order <= self.previous:
            raise ValueError("unordered or duplicate snapshot key")
        self.previous = order
        self.counts[entity] += 1
        return record

    def footer(self) -> _Footer:
        return _Footer(type="footer", counts=self.counts, sha256=self.digest.hexdigest())


def _line(item: object) -> bytes:
    return json.dumps(item, separators=(",", ":"), ensure_ascii=False).encode() + b"\n"


def encode_snapshot(header: Header, rows: Iterable[tuple[str, Row]]) -> Iterator[bytes]:
    """Stream rows in schema and key order. Include the header in the checksum."""
    line = _line(header.model_dump(mode="json"))
    check = _Integrity(line)
    yield line
    for entity, row in rows:
        record = check.record(entity, row)
        line = _line({"type": entity, "data": record.data})
        check.digest.update(line)
        yield line
    yield _line(check.footer().model_dump())


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON member")
    return result


def _decode(line: bytes) -> dict[str, Any]:
    value = json.loads(line.decode(), object_pairs_hook=_unique)
    if not isinstance(value, dict) or not line.endswith(b"\n"):
        raise ValueError("invalid JSONL record")
    return value


def _header(line: bytes) -> Header:
    header = Header.model_validate(_decode(line))
    if (header.model_fields_set != Header.model_fields.keys()
            or header.format_version != 1 or header.scope != _SCOPE):
        raise ValueError("incomplete or incompatible snapshot header")
    return header


def _records(file: BinaryIO, first: bytes) -> Iterator[_Record]:
    check = _Integrity(first)
    for line in file:
        item = _decode(line)
        entity = item.get("type")
        if entity == "footer":
            footer = _Footer.model_validate(item)
            if footer != check.footer() or file.read(1):
                raise ValueError("snapshot integrity check failed")
            return
        if not isinstance(entity, str) or entity not in ENTITIES or item.keys() != {"type", "data"}:
            raise ValueError("unexpected snapshot record")
        check.digest.update(line)
        yield check.record(entity, ENTITIES[entity].model_validate(item["data"]))
    raise ValueError("missing snapshot footer")


def _pairs(left: Iterator[_Record], right: Iterator[_Record]) -> Iterator[tuple[_Record | None, _Record | None]]:
    """Merge the two ordered streams without materializing unchanged entities."""
    a, b = next(left, None), next(right, None)
    while a is not None or b is not None:
        if b is None or (a is not None and a.order < b.order):
            yield a, None
            a = next(left, None)
        elif a is None or b.order < a.order:
            yield None, b
            b = next(right, None)
        else:
            yield a, b
            a, b = next(left, None), next(right, None)


def diff_snapshots(before: Path, after: Path) -> list[dict[str, Any]]:
    """Return changes only after validating both files, including both footers."""
    changes: list[dict[str, Any]] = []
    versions: dict[int, tuple[int | None, int | None]] = {}
    affected: set[int] = set()
    with before.open("rb") as left, after.open("rb") as right:
        first, second = left.readline(), right.readline()
        if _header(first).deployment != _header(second).deployment:
            raise ValueError("different deployments")
        for a, b in _pairs(_records(left, first), _records(right, second)):
            row = a or b
            assert row is not None
            entity = row.entity
            old, new = a.data if a else {}, b.data if b else {}
            if entity == "flows":
                versions[row.data["id"]] = old.get("fact_version"), new.get("fact_version")
            key = {k: row.data[k] for k in ENTITIES[entity].key}
            fields = {
                k: {"before": old.get(k), "after": new.get(k)}
                for k in row.data if k not in key and k not in ("activity_version", "last_seen_at")
                and (not a or not b or old[k] != new[k])
            }
            if a and b and not fields:
                continue
            related = {
                data[name] for data in (old, new)
                for name in ("flow_id", "source_flow_id", "target_flow_id")
                if data.get(name) is not None
            }
            if entity == "flows":
                related.add(row.data["id"])
                for name in ("depends_on", "child_flow_ids"):
                    if name in fields:
                        related.update(set(old.get(name, [])) ^ set(new.get(name, [])))
            affected.update(related)
            change = "changed" if a and b else "added" if b else "removed"
            if entity == "workers" and b is None:
                change = "unknown"
            changes.append({
                "entity": entity, "key": key, "change": change, "flow_ids": sorted(related), "fields": fields,
            })
    for flow_id in sorted(affected):
        start, end = versions.get(flow_id, (None, None))
        interval = f"({start}, {end}]" if start is not None and end is not None and start <= end else None
        changes.append({"flow_id": flow_id, "after_version": start, "through_version": end, "interval": interval})
    return changes
