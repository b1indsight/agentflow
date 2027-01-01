"""Permanent collected versions, Flow ledger, inference notices, and browser agent inputs."""

import hashlib
import json
import re
from datetime import datetime
from difflib import unified_diff
from pathlib import Path
from typing import Literal

from psycopg.types.json import Jsonb
from pydantic import Field, TypeAdapter, ValidationError

from app.contracts.console import (
    ActivityItem,
    ActivityPage,
    ConsoleFailure,
    ContentPage,
    InferenceNotice,
    InferenceNoticePage,
)
from app.contracts.conversation import ConversationFailure, HistoryItem
from app.contracts.input_images import image_ref
from app.contracts.turn import TurnContext
from app.domain.ask import InferenceSummary
from app.domain.flow_policy import (
    ORIGIN_KINDS,
    FlowFact,
    FlowTrigger,
    ReplayFailure,
    VersionedFlowFact,
)
from app.domain.models import Flow
from app.github.console import Observation, display_body
from app.github.text import visible_text
from app.persistence.console_page import Cursor, resolve_snapshot, slice_page, source_statuses
from app.persistence.database import LIVE_FLOW_SQL, Database, Repository, Row, required
from app.persistence.history_archive import (
    MAX_HISTORY_SLOTS,
    ArchivedHistory,
    HistorySlot,
    HistoryWriter,
    read_history_body,
)
from app.persistence.job_activity import activity_alias, activity_keys, object_key_sql

_FLOW_FACT_TITLES = {
    "created": "Flow 创建",
    "snapshot": "账本起点快照",
    "job_enqueued": "任务入队",
    "job_claimed": "任务已派发",
    "assignment_requeued": "派发收回后重新排队",
    "execution_uncertain": "执行状态无法确认",
    "result_failed": "结果失败",
    "delivery_baseline_rejected": "PR 分支已变化",
    "delivery_applied": "交付已应用",
    "finalization_requested": "请求收尾",
    "cleanup_applied": "清理结果已应用",
    "retry_requested": "请求重试",
    "attempt_started": "重新开工",
    "archive": "Flow 归档",
    "merge": "已确认合并",
    "archive_correction": "归档结果自动更正",
    "titled": "标题已生成",
}
_TRIGGER: TypeAdapter[FlowTrigger] = TypeAdapter(FlowTrigger)
_ATTEMPT_FACTS = frozenset({"archive", "merge", "archive_correction", "attempt_started"})
# Keep in sync with console_preserve_evidence: every other source='flow' kind is the ledger.
FLOW_FACT_SQL = "source='flow' AND kind NOT IN ('state','baseline','inference_exhausted')"


def _fact_trigger(kind: str, metadata: dict[str, object]) -> FlowTrigger | None:
    """Resolve the same optional provenance for live spans and historical replay."""
    if kind == "titled":
        value = metadata.get("job_id")
    elif kind in ("merge", "archive_correction"):
        value = metadata.get("origin")
    else:
        value = metadata.get("trigger")
    if value is None:
        return None
    try:
        return _TRIGGER.validate_python(value, strict=True)
    except ValidationError:
        # Unknown provenance must never invalidate an otherwise usable ledger.
        return None


class FactDecodeFailure(ReplayFailure):
    """Keep the decoded prefix so callers can check for earlier replay failures."""

    def __init__(self, version: int, reason: str, prefix: list[VersionedFlowFact]) -> None:
        super().__init__(version, reason)
        self.prefix = prefix


class ActivityCursor(Cursor):
    flow: int
    snapshot: int
    time: datetime
    key: str
    parent: str | None
    versions: str | None = None
    revision: int = 0


def _display_body(alias: str) -> str:
    prefix = f"{alias}." if alias else ""
    # Only migration may read legacy Worker bodies.
    return (
        f"CASE WHEN {prefix}source='worker' THEN '' ELSE "
        f"regexp_replace({prefix}body, E'\\n\\n<!-- flowtool:effect:[0-9a-f]{{64}} -->$', '') END"
    )


def _display_identity(alias: str) -> str:
    return f"coalesce({alias}.metadata->'_history'->>'display',{_display_body(alias)})"


_CURRENT_DISPLAY_BODY = _display_body("current")
# A worker slot's message time orders the timeline, not successive observations of that slot.
_OBJECT_KEY = f"CASE WHEN source='workflow_result' THEN {object_key_sql('key')} ELSE key END"
_LATEST_ORDER = "ORDER BY object_key,deleted DESC,CASE WHEN source!='worker' THEN updated_at END DESC,version DESC"


# Metadata-only observations do not make a comment look edited. The predecessor
# belongs to this immutable version, never to a newer page/snapshot.
_PREVIOUS = (
    "CASE WHEN NOT current.deleted THEN (SELECT p.version FROM console_activity p"
    " WHERE p.flow_id=current.flow_id AND p.version<current.version"
    " AND p.key IN (current.key, CASE WHEN current.source='workflow_result' THEN "
    f"{object_key_sql('current.key', alternate=True)} ELSE current.key END)"
    " AND (current.source='worker' OR p.updated_at<=current.updated_at) AND NOT p.deleted"
    f" AND (p.title,{_display_identity('p')}) IS DISTINCT FROM "
    f"(current.title,{_display_identity('current')})"
    " ORDER BY CASE WHEN p.source!='worker' THEN p.updated_at END DESC,p.version DESC LIMIT 1) END AS previous_version"
)
_SELECT = (
    "key,version,attempt_id,source,kind,occurred_at,updated_at,observed_at,author,title,"
    f"CASE WHEN key LIKE 'github:%%' THEN {_CURRENT_DISPLAY_BODY} ELSE left({_CURRENT_DISPLAY_BODY},2000) END AS body,"
    f"length({_CURRENT_DISPLAY_BODY}) AS body_length,"
    "url,parent_key,deleted,metadata,"
    "(source!='flow' AND source!='worker' AND occurred_at<%s) AS prior," + _PREVIOUS
)


def _digest(content: dict[str, object]) -> str:
    return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _preview(root: Path | None, flow_id: int, row: Row) -> ActivityItem:
    # Keep unmigrated metadata visible without blocking other activities on this page.
    if row["source"] == "worker" and "_history" in row["metadata"]:
        text = read_history_body(root, flow_id, row)
        row.update(body=text[:2000], body_length=len(text))
    # A historical HTML comment can span the preview boundary. Filter before slicing.
    if row["key"].startswith("github:"):
        body = display_body(row["kind"], row["body"])
        metadata = row["metadata"]
        if isinstance(excerpt := metadata.get("code_excerpt"), str):
            metadata = {**metadata, "code_excerpt": visible_text(excerpt, kind="code")}
        row = {**row, "metadata": metadata, "title": visible_text(row["title"], kind="plain"), "body": body[:2000],
               "body_length": len(body)}
    return ActivityItem.model_validate(row)


def _escape_nul(item: Observation) -> Observation:
    updates: dict[str, object] = {
        field: value.replace("\0", "\\u0000")
        for field in ("key", "source", "kind", "author", "title", "body", "url", "parent_key")
        if isinstance(value := getattr(item, field), str)
    }
    updates["metadata"] = {
        key.replace("\0", "\\u0000"): value.replace("\0", "\\u0000") if isinstance(value, str) else value
        for key, value in item.metadata.items()
    }
    escaped = item.model_copy(update=updates)
    if escaped != item:
        escaped = escaped.model_copy(
            update={"metadata": {**escaped.metadata, "unsupported_characters_escaped": True}},
        )
    return escaped


class ActivityStore(Repository):
    """Serialize publication with its archive rows, without sequence/commit visibility gaps."""

    def __init__(self, db: Database, history_root: Path | None = None) -> None:
        super().__init__(db)
        self.history_root = history_root

    def archived_history(
        self, flow_id: int, attempt_id: int, previous: int = 0,
    ) -> ArchivedHistory:
        """Open a published snapshot. Readiness belongs to the publisher."""
        if self.history_root is None:
            raise ConversationFailure("history_unavailable")
        # An append can extend an MCP cursor. Editing a previously visible slot
        # invalidates the counts and pending tool pairs saved with that cursor.
        slots = self._db.all(
            "WITH slots AS (SELECT min(a.version) AS first,max(a.version) AS latest,"
            " bool_and(a.metadata ? '_history') AS indexed,"
            " count(DISTINCT coalesce(a.metadata->'_history'->>'public',a.version::text)) AS projections"
            " FROM console_activity a"
            " JOIN attempts t ON t.id=a.attempt_id AND t.flow_id=a.flow_id"
            " JOIN console_sync s ON s.flow_id=a.flow_id AND s.source='worker'"
            " JOIN console_sync c ON c.flow_id=a.flow_id AND c.source=%s"
            " WHERE a.flow_id=%s AND a.attempt_id=%s AND a.source='worker'"
            " AND NOT s.pending AND s.status IN ('available','partial')"
            " AND c.status='available' AND c.last_success_at IS NOT NULL AND NOT c.worker_scan_clean"
            " GROUP BY a.key)"
            " SELECT first,latest,indexed,(first<=%s AND latest>%s AND projections>1) AS changed,"
            " metadata->>'record_id' AS record_id,metadata->'_history' AS ref"
            " FROM slots JOIN console_activity ON flow_id=%s AND version=latest ORDER BY first LIMIT %s",
            (f"worker:{attempt_id}", flow_id, attempt_id,
             previous, previous, flow_id, MAX_HISTORY_SLOTS + 1),
            model=HistorySlot,
        )
        if len(slots) > MAX_HISTORY_SLOTS:
            raise ConversationFailure("history_limit")
        if not slots or not all(slot.indexed for slot in slots):
            raise ConversationFailure("history_unavailable")
        version = max(slot.latest for slot in slots)
        if version < previous or any(slot.changed for slot in slots):
            raise ConversationFailure("cursor_invalid")
        return ArchivedHistory(self.history_root, flow_id, attempt_id, version, tuple(slots))

    def append_worker(self, flow_id: int, item: Observation, writer: HistoryWriter, record: HistoryItem) -> bool:
        if item.source != "worker" or not item.attempt_id or item.key.startswith("flow:"):
            raise ValueError("missing worker history identity")
        return self._append(flow_id, item, writer, record)

    def append(self, flow_id: int, item: Observation) -> bool:
        """Collect external versions without allowing them to impersonate workflow evidence."""
        if item.source == "worker":
            raise ValueError("Worker activity requires an indexed history record")
        if item.source == "flow" or item.key.startswith("flow:"):
            raise ValueError("Flow evidence requires the internal activity writer")
        return self._append(flow_id, item)

    def append_flow(
        self,
        flow_id: int,
        attempt_id: int,
        kind: str,
        *,
        occurred_at: datetime,
        metadata: dict[str, str | int | bool | None],
        turn: TurnContext | None = None,
        trigger: FlowTrigger | None = None,
    ) -> bool:
        """Append one immutable Flow ledger fact, sharing the ordinary publication fence.

        Call from the workflow transaction after validating the fact. These records
        are durable evidence, not mutable display-object versions or an Attempt entity.
        A repeated once-per-attempt fact is idempotent; a conflicting one is rejected.
        """
        if attempt_id < 1 or kind not in _FLOW_FACT_TITLES:
            raise ValueError("invalid Flow activity identity")
        with self._db.transaction() as tx:
            head = tx.one(
                "SELECT activity_version FROM console_flows WHERE flow_id=%s FOR UPDATE", (flow_id,),
            )
            if head is None:
                raise ConsoleFailure("flow_not_found", 404)
            if kind in _ATTEMPT_FACTS:
                key = f"flow:{flow_id}:attempt:{attempt_id}:{kind}"
            elif kind in ORIGIN_KINDS:
                key = f"flow:{flow_id}:{kind}"
            else:
                # Repeatable transitions are identified by the version this lock reserves.
                key = f"flow:{flow_id}:fact:{head['activity_version'] + 1}"
            if turn:
                metadata = {**metadata, "turn": turn.model_dump_json()}
            item = Observation(
                key=key, attempt_id=attempt_id, source="flow", kind=kind,
                occurred_at=occurred_at, updated_at=occurred_at, author=turn.source if turn else "AgentFlow",
                title=_FLOW_FACT_TITLES[kind], metadata=metadata,
            )
            activity = ActivityStore(tx)
            if kind in _ATTEMPT_FACTS:
                previous = activity.flow_event(flow_id, attempt_id, kind)
                if previous is not None:
                    # Compare immutable business evidence, not its presentation.
                    if previous.occurred_at != occurred_at or previous.metadata != metadata:
                        raise ValueError("conflicting immutable Flow activity")
                    return False
            return activity._append(flow_id, item, trigger=trigger)

    def activity_head(self, flow_id: int) -> int:
        """Include non-ledger rows in the upper bound for a diagnostic read."""
        head = self._db.scalar("SELECT activity_version FROM console_flows WHERE flow_id=%s", (flow_id,))
        if head is None:
            raise ValueError("missing Flow activity head")
        return head

    def versioned_flow_facts(
        self, flow_id: int, through_version: int | None = None,
    ) -> list[VersionedFlowFact]:
        """Read facts in replay order, cutting off even malformed later evidence in SQL."""
        rows = self._db.all(
            "SELECT version,observed_at,kind,attempt_id,occurred_at,metadata FROM console_activity"
            f" WHERE flow_id=%s AND {FLOW_FACT_SQL}"
            " AND (%s::bigint IS NULL OR version<=%s) ORDER BY version",
            (flow_id, through_version, through_version),
        )
        facts: list[VersionedFlowFact] = []
        for row in rows:
            metadata = row["metadata"]
            if not isinstance(metadata, dict):
                raise FactDecodeFailure(row["version"], "invalid ledger metadata", facts)
            trigger = _fact_trigger(row["kind"], metadata)
            metadata.pop("trigger", None)
            try:
                fact = FlowFact.model_validate({**row, "trigger": trigger})
            except ValidationError as error:
                raise FactDecodeFailure(row["version"], "invalid ledger fact", facts) from error
            facts.append(VersionedFlowFact(row["version"], row["observed_at"], fact))
        return facts

    def flow_facts(self, flow_id: int) -> list[FlowFact]:
        """Read just the business facts for callers that do not need their positions."""
        return [entry.fact for entry in self.versioned_flow_facts(flow_id)]

    def flow_event(self, flow_id: int, attempt_id: int, kind: str) -> Observation | None:
        """Read original workflow evidence, never the folded conversation projection."""
        return self._db.one(
            "SELECT key,attempt_id,source,kind,occurred_at,updated_at,author,title,body,"
            " url,parent_key,deleted,metadata-'trigger' AS metadata FROM console_activity"
            " WHERE flow_id=%s AND attempt_id=%s AND source='flow' AND kind=%s",
            (flow_id, attempt_id, kind), model=Observation,
        )

    def archived(self, flow_id: int, attempt_id: int) -> Observation | None:
        return self.flow_event(flow_id, attempt_id, "archive")

    def history(self, flow_id: int, attempt_id: int | None = None) -> list[ActivityItem]:
        """Read the Flow audit in version order, optionally scoped to one execution."""
        return self._db.all(
            "SELECT key,version,attempt_id,source,kind,occurred_at,updated_at,observed_at,author,"
            "title,body,length(body) AS body_length,url,parent_key,deleted,metadata,"
            "FALSE AS prior FROM console_activity WHERE flow_id=%s AND source='flow'"
            + (" AND attempt_id=%s" if attempt_id is not None else "") + " ORDER BY version",
            (flow_id, attempt_id) if attempt_id is not None else (flow_id,),
            model=ActivityItem,
        )

    def _append(
        self, flow_id: int, item: Observation, writer: HistoryWriter | None = None, record: HistoryItem | None = None,
        *, trigger: FlowTrigger | None = None,
    ) -> bool:
        # PostgreSQL TEXT/JSONB cannot store NUL. Keep its visible escape and disclose
        # the encoding; hash the original so a literal escape is a different version.
        content = item.model_dump(mode="json", exclude={"source"})
        alias = activity_alias(item.key) if item.source == "workflow_result" else None
        item = _escape_nul(item)
        stored_alias = alias.replace("\0", "\\u0000") if alias else None
        keys = [item.key, stored_alias] if stored_alias else [item.key]
        with self._db.transaction() as tx:
            row = tx.one(
                "SELECT c.activity_version,f.history_only,f.trace_id FROM console_flows c"
                " JOIN flows f ON f.id=c.flow_id WHERE c.flow_id=%s FOR UPDATE OF c", (flow_id,),
            )
            if row is None:
                raise ConsoleFailure("flow_not_found", 404)
            if row["history_only"]:
                if item.source == "flow":
                    raise ValueError("flow_read_only")
                return False
            previous = tx.one(
                "SELECT parent_key,digest,attempt_id FROM console_activity"
                " WHERE flow_id=%s AND key=ANY(%s) ORDER BY version DESC LIMIT 1",
                (flow_id, keys),
            )
            if previous and previous["attempt_id"] is not None:
                if item.attempt_id is not None and item.attempt_id != previous["attempt_id"]:
                    raise ValueError("activity object cannot move to another Attempt")
                item = item.model_copy(update={"attempt_id": previous["attempt_id"]})
                content["attempt_id"] = previous["attempt_id"]
            if previous and previous["parent_key"] and item.parent_key is None:
                item = item.model_copy(update={"parent_key": previous["parent_key"]})
                content["parent_key"] = previous["parent_key"]
            # The Attempt-local JSONL line stays stable across changes to transport IDs and display metadata.
            digest = hashlib.sha256(HistoryWriter.encode(record)).hexdigest() if record is not None else _digest(content)
            # Worker slots, thread resolution and check enrichment have no remote revision clock.
            # Keep A→B→A transitions; repeated reads of the current A are still idempotent.
            if item.source == "worker" or item.kind in ("thread", "check"):
                duplicate = bool(previous and previous["digest"] == digest)
            elif alias:
                # Each stored spelling must match its own digest of the pre-escape content.
                alias_digest = _digest({**content, "key": alias})
                duplicate = tx.exists(
                    "SELECT 1 FROM console_activity WHERE flow_id=%s"
                    " AND (key,digest) IN ((%s,%s),(%s,%s))",
                    (flow_id, item.key, digest, stored_alias, alias_digest),
                )
            else:
                duplicate = tx.exists(
                    "SELECT 1 FROM console_activity WHERE flow_id=%s AND key=%s AND digest=%s",
                    (flow_id, item.key, digest),
                )
            if duplicate:
                return False
            metadata: dict[str, object] = dict(item.metadata)
            # Attach provenance only after digest and duplicate checks.
            if trigger is not None:
                metadata["trigger"] = trigger
            if writer is not None and record is not None:
                metadata["_history"] = writer.add(record)
            version = row["activity_version"] + 1
            tx.exec(
                "INSERT INTO console_activity(flow_id,version,attempt_id,key,source,kind,occurred_at,updated_at,"
                "author,title,body,url,parent_key,deleted,metadata,digest)"
                " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (flow_id, version, item.attempt_id, item.key, item.source, item.kind,
                 item.occurred_at, item.updated_at, item.author, item.title, "" if record is not None else item.body,
                 item.url, item.parent_key, item.deleted, Jsonb(metadata), digest),
            )
            tx.exec("UPDATE console_flows SET activity_version=%s WHERE flow_id=%s", (version, flow_id))
            if item.source == "flow" and item.kind in _FLOW_FACT_TITLES:
                assert item.attempt_id is not None
                source = _fact_trigger(item.kind, metadata)
                tx.spans.transition(row["trace_id"], flow_id, item.attempt_id, version, item.kind,
                                    source if isinstance(source, int) else None)
            if item.source == "issue.description" and not item.deleted:
                tx.exec(
                    "UPDATE console_flows SET state_version=state_version+CASE WHEN title IS DISTINCT FROM %s"
                    " THEN 1 ELSE 0 END,title=%s,title_updated_at=%s"
                    " WHERE flow_id=%s AND (title_updated_at IS NULL OR title_updated_at<=%s)",
                    (item.title, item.title, item.updated_at, flow_id, item.updated_at),
                )
        return True

    def _head(self, flow_id: int) -> Row:
        row = self._db.one(
            "SELECT activity_version,(facts->>'created_at')::timestamptz AS created_at"
            " FROM console_flows WHERE flow_id=%s",
            (flow_id,),
        )
        if row is None:
            raise ConsoleFailure("flow_not_found", 404)
        return row

    def page(
        self,
        flow_id: int,
        *,
        cursor: str | None = None,
        snapshot: int | None = None,
        limit: int = 20,
        since: int | None = None,
        parent: str | None = None,
        backward: bool = False,
    ) -> ActivityPage:
        """Read chronologically. Backward reads end at the cursor (inclusive) or the latest item."""
        if backward and parent is not None:
            raise ConsoleFailure("cursor_invalid")
        head = self._head(flow_id)
        position = ActivityCursor.decode(cursor) if cursor else None
        if position and (position.flow != flow_id or position.parent != parent or position.versions is not None):
            raise ConsoleFailure("cursor_invalid")
        snapshot = resolve_snapshot(
            head["activity_version"], snapshot, position.snapshot if position else None,
            pin_snapshot=parent is not None, since=since,
        )
        prefix = (
            f"WITH latest AS (SELECT DISTINCT ON (object_key) *, {_OBJECT_KEY} AS object_key FROM console_activity"
            f" WHERE flow_id=%s AND version<=%s AND source!='flow' {_LATEST_ORDER}) "
        )
        # Top-level cached intervals use the same UTF-8 key ordering in the browser.
        order = 'occurred_at,key COLLATE "C"' if parent is None else "occurred_at,key"
        comparison = "<=" if backward else ">"
        boundary = f" AND ({order}){comparison}(%s,%s)" if position else ""
        sort = 'occurred_at DESC,key COLLATE "C" DESC' if backward else order
        with self._db.read_snapshot() as tx:
            total = int(tx.scalar(
                prefix + "SELECT count(*) FROM latest WHERE parent_key IS NOT DISTINCT FROM %s",
                (flow_id, snapshot, parent),
            ))
            rows = tx.all(
                f"{prefix}SELECT {_SELECT} FROM latest current WHERE parent_key IS NOT DISTINCT FROM %s"
                f"{boundary} ORDER BY {sort} LIMIT %s",
                (flow_id, snapshot, head["created_at"], parent,
                 *((position.time, position.key) if position else ()), limit + 1),
            )

        def encode(row: Row) -> str:
            return ActivityCursor(
                flow=flow_id, snapshot=snapshot, time=row["occurred_at"], key=row["key"], parent=parent,
            ).encode()

        # The extra row is both the inclusive end of the previous page and the
        # exclusive forward cursor for reloading this page after body eviction.
        extra = rows.pop() if len(rows) > limit else None
        previous = encode(extra) if backward and extra else None
        more = not backward and extra is not None
        if backward:
            rows.reverse()
        # Live readers retain a tail position even at EOF; reply cursors still end there.
        next_cursor = cursor if parent is None else None
        if rows and (more or parent is None):
            next_cursor = encode(rows[-1])
        return ActivityPage(
            previous_cursor=previous,
            items=[_preview(self.history_root, flow_id, row) for row in rows],
            snapshot=snapshot,
            total=total,
            has_more=more,
            next_cursor=next_cursor,
            sources=source_statuses(self._db, flow_id),
            changes=self._changes(flow_id, since, snapshot) if since is not None else {},
        )

    def _changes(self, flow_id: int, before: int, after: int) -> dict[str, int]:
        """Compare visible versions, including old edits/deletions and early backfill."""
        snapshot_cte = (
            f"SELECT DISTINCT ON(object_key) {_OBJECT_KEY} AS object_key,version,occurred_at,deleted,title,body,source,"
            "metadata,author,kind,url,parent_key FROM console_activity"
            f" WHERE flow_id=%s AND version<=%s AND source!='flow' {_LATEST_ORDER}"
        )
        rows = self._db.all(
            f"WITH old AS ({snapshot_cte}), new AS ({snapshot_cte})"
            " SELECT CASE WHEN n.deleted THEN 'deleted' WHEN o.object_key IS NOT NULL THEN 'edited'"
            " WHEN n.occurred_at<(SELECT max(occurred_at) FROM old) THEN 'backfilled' ELSE 'new' END AS kind,"
            " count(*) AS n FROM new n LEFT JOIN old o USING(object_key)"
            f" WHERE n.version IS DISTINCT FROM o.version AND (o.object_key IS NULL OR (n.title,{_display_identity('n')},"
            f"n.deleted,n.metadata-'_history',n.author,n.url,n.parent_key) IS DISTINCT FROM (o.title,{_display_identity('o')},"
            "o.deleted,o.metadata-'_history',o.author,o.url,o.parent_key)) GROUP BY 1",
            (flow_id, before, flow_id, after),
        )
        return {row["kind"]: row["n"] for row in rows}

    def versions(
        self,
        flow_id: int,
        key: str,
        *,
        cursor: str | None = None,
        snapshot: int | None = None,
        limit: int = 20,
    ) -> ActivityPage:
        head = self._head(flow_id)
        position = ActivityCursor.decode(cursor) if cursor else None
        if position and (position.flow != flow_id or position.versions != key):
            raise ConsoleFailure("cursor_invalid")
        snapshot = resolve_snapshot(head["activity_version"], snapshot, position.snapshot if position else None)
        keys = activity_keys(key)
        with self._db.read_snapshot() as tx:
            total = int(tx.scalar(
                "SELECT count(*) FROM console_activity WHERE flow_id=%s AND key=ANY(%s) AND version<=%s",
                (flow_id, keys, snapshot),
            ))
            rows = tx.all(
                f"SELECT {_SELECT} FROM console_activity current WHERE flow_id=%s AND key=ANY(%s)"
                " AND version>%s AND version<=%s ORDER BY version LIMIT %s",
                (head["created_at"], flow_id, keys, position.revision if position else 0, snapshot, limit + 1),
            )
        page, more = slice_page(rows, limit)
        return ActivityPage(
            items=[_preview(self.history_root, flow_id, row) for row in page],
            snapshot=snapshot,
            total=total,
            has_more=more,
            sources=[],
            next_cursor=ActivityCursor(
                flow=flow_id, snapshot=snapshot, time=page[-1]["occurred_at"],
                key=key, parent=None, versions=key, revision=page[-1]["version"],
            ).encode() if more else None,
        )

    def content(
        self,
        flow_id: int,
        key: str,
        version: int,
        offset: int,
        limit: int = 16384,
        *,
        compare: bool = False,
    ) -> ContentPage:
        if compare:
            # A patch must be complete to preserve its headers, hunks and line coordinates.
            if offset != 0:
                raise ConsoleFailure("offset_invalid", 422)
            text, previous = self._comparison(flow_id, key, version)
            return ContentPage(
                key=key, version=version, previous_version=previous,
                text=text, total=len(text), next_offset=None,
            )
        body = _display_body("")
        row = self._db.one(
            f"SELECT kind,source,attempt_id,metadata,CASE WHEN key LIKE 'github:%%' THEN {body} ELSE substring({body} FROM %s FOR %s) END AS text,"
            f"length({body}) AS n"
            " FROM console_activity WHERE flow_id=%s AND key=ANY(%s) AND version=%s",
            (offset + 1, limit, flow_id, activity_keys(key), version),
        )
        if row is None:
            raise ConsoleFailure("content_not_found", 404)
        if row["source"] == "worker":
            archived = read_history_body(self.history_root, flow_id, row)
            row.update(text=archived[offset:offset + limit], n=len(archived))
        elif key.startswith("github:"):
            text = display_body(row["kind"], row["text"])
            row.update(text=text[offset:offset + limit], n=len(text))
        if offset > row["n"]:
            raise ConsoleFailure("offset_invalid", 422)
        end = offset + len(row["text"])
        return ContentPage(
            key=key, version=version, text=row["text"], total=row["n"],
            next_offset=end if end < row["n"] else None,
        )

    def _comparison(self, flow_id: int, key: str, version: int) -> tuple[str, int]:
        """Compare complete immutable text, with explicit CPU/input budgets, never a clipped diff."""
        with self._db.read_snapshot() as tx:
            current = tx.one(
                f"SELECT kind,source,attempt_id,metadata,left({_CURRENT_DISPLAY_BODY},65537) AS body,left(title,4097) AS title,{_PREVIOUS}"
                " FROM console_activity current WHERE flow_id=%s AND key=ANY(%s) AND version=%s",
                (flow_id, activity_keys(key), version),
            )
            if current is None:
                raise ConsoleFailure("content_not_found", 404)
            previous = current["previous_version"]
            if previous is None:
                raise ConsoleFailure("previous_version_not_found", 404)
            old = required(tx.one(
                f"SELECT kind,source,attempt_id,metadata,left({_display_body('')},65537) AS body,left(title,4097) AS title"
                " FROM console_activity WHERE flow_id=%s AND key=ANY(%s) AND version=%s",
                (flow_id, activity_keys(key), previous),
            ))
        for item in (old, current):
            if item["source"] == "worker":
                item["body"] = read_history_body(self.history_root, flow_id, item)
            if len(item["body"]) > 65536 or len(item["title"]) > 4096:
                raise ConsoleFailure("diff_too_large", 422)
            if key.startswith("github:"):
                item["title"] = visible_text(item["title"], kind="plain")
                item["body"] = display_body(item["kind"], item["body"])
        # Splitting on LF keeps trailing empty lines and CRLF changes visible.
        before = (old["title"] + "\n\n" + old["body"]).split("\n")
        after = (current["title"] + "\n\n" + current["body"]).split("\n")
        if max(len(before), len(after)) > 2000:
            raise ConsoleFailure("diff_too_large", 422)
        return "\n".join(unified_diff(before, after, fromfile="上一版", tofile="当前版本", lineterm="")), previous


class NoticeCursor(Cursor):
    query: Literal["inference-notices"] = "inference-notices"
    flow: int = Field(gt=0)
    snapshot: int = Field(ge=0)
    time: datetime
    key: str = Field(min_length=1, max_length=512)


def _notice(row: Row) -> InferenceNotice:
    metadata = row["metadata"]
    historical = (not row["live"] or row["batch_state"] not in {"ready", "waiting"}
                  or (row["batch_state"] == "ready" and row["has_decision"]))
    if historical:
        condition = "该批次已继续处理、结束或被取代；这是一条历史通知，不会因此重新推理。"
    elif row["batch_state"] == "ready":
        condition = "批次等待处理已保存的推理结果，同一评审上下文不会自动重试。"
    else:
        condition = "批次正在等待新的有效 PR 反馈等现有触发；仅修复配置或刷新页面不会重新推理。"
    return InferenceNotice(
        key=row["key"], batch_id=metadata["batch_id"], occurred_at=row["occurred_at"],
        updated_at=row["updated_at"], attempts=metadata["attempts"], max_attempts=metadata["max_attempts"],
        last_failure_code=metadata["last_failure_code"], last_worker_id=metadata["last_worker_id"],
        backend=metadata["backend"], stop_reason=metadata["stop_reason"],
        elapsed_ms=metadata["elapsed_ms"], historical=historical, next_condition=condition,
    )


class InferenceNoticeStore(Repository):
    """Append stable summaries and page the latest version of each batch within a snapshot."""

    def append(self, flow_id: int, batch_id: int, summary: InferenceSummary) -> bool:
        if not summary.notify:
            return False
        with self._db.transaction() as tx:
            # A delayed result still belongs to its frozen Job/Attempt, even after
            # the batch's current inference job or the Flow's Attempt has changed.
            attempt_id = tx.scalar(
                "SELECT j.attempt_id FROM jobs j JOIN review_batches b ON b.id=%s AND b.flow_id=j.flow_id"
                " AND b.attempt_id=j.attempt_id"
                " WHERE j.flow_id=%s AND j.budget IS NOT NULL"
                " AND j.budget->>'logical_call_id'=%s"
                " AND (j.budget->>'batch_id')::bigint=b.id",
                (batch_id, flow_id, summary.logical_call_id),
            )
            if attempt_id is None:
                raise ValueError("inference notice does not belong to Flow/batch")
            # This validated internal notice is not an external conversation observation.
            return ActivityStore(tx)._append(flow_id, Observation(
                key=f"inference-exhausted:{batch_id}", source="flow", kind="inference_exhausted",
                attempt_id=attempt_id,
                author="controller", occurred_at=summary.finished_at, updated_at=summary.finished_at,
                title="推理尝试未成功", metadata={
                    "batch_id": batch_id, "logical_call_id": summary.logical_call_id,
                    "attempts": summary.attempts, "max_attempts": summary.max_attempts,
                    "stop_reason": summary.stop_reason, "last_failure_code": summary.last_failure_code,
                    "last_worker_id": summary.last_worker_id, "backend": summary.backend,
                    "elapsed_ms": summary.elapsed_ms,
                },
            ))

    def page(self, flow_id: int, *, cursor: str | None = None, snapshot: int | None = None,
             limit: int = 20) -> InferenceNoticePage:
        if not 1 <= limit <= 100:
            raise ConsoleFailure("limit_invalid")
        position = NoticeCursor.decode(cursor) if cursor else None
        if position is not None and position.flow != flow_id:
            raise ConsoleFailure("cursor_invalid")
        with self._db.read_snapshot() as tx:
            head = tx.one(
                "SELECT activity_version FROM console_flows WHERE flow_id=%s", (flow_id,),
            )
            if head is None:
                raise ConsoleFailure("flow_not_found", 404)
            snapshot = resolve_snapshot(head["activity_version"], snapshot, position.snapshot if position else None)
            after = " AND (current.updated_at,current.key)<(%s,%s)" if position else ""
            params: list[object] = [flow_id, snapshot]
            if position:
                params.extend((position.time, position.key))
            params.append(limit + 1)
            rows = tx.all(
                "WITH current AS (SELECT DISTINCT ON (key) flow_id,key,metadata,occurred_at,updated_at"
                " FROM console_activity WHERE flow_id=%s AND version<=%s"
                " AND source='flow' AND kind='inference_exhausted' ORDER BY key,version DESC)"
                " SELECT current.*,b.state AS batch_state,b.decision IS NOT NULL AS has_decision,"
                f" coalesce({LIVE_FLOW_SQL}"
                " AND a.delivery_state='open' AND a.id=b.attempt_id,FALSE) AS live"
                " FROM current JOIN flows f ON f.id=current.flow_id"
                " JOIN attempts a ON a.id=f.current_attempt_id"
                " LEFT JOIN review_batches b ON b.id=(current.metadata->>'batch_id')::bigint"
                f" AND b.flow_id=current.flow_id WHERE TRUE{after}"
                " ORDER BY current.updated_at DESC,current.key DESC LIMIT %s",
                params,
            )
        page, more = slice_page(rows, limit)
        items = [_notice(row) for row in page]
        return InferenceNoticePage(
            items=items, snapshot=snapshot, has_more=more,
            next_cursor=NoticeCursor(flow=flow_id, snapshot=snapshot, time=items[-1].updated_at,
                                     key=items[-1].key).encode() if more else None,
        )


class AgentInputStore(Repository):
    """Store browser messages, idempotency keys, and image references under the workflow lock."""

    def save_images(self, flow_id: int, images: list[str]) -> None:
        with self._db.connection() as conn:
            for url in images:
                conn.execute("INSERT INTO flow_input_images VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                             (flow_id, image_ref(url), url))

    def image_budget_exceeded(self, flow_id: int) -> bool:
        # Pending inputs can be combined into one assignment. Bound the worst-case wire size.
        size = self._db.scalar(
            "SELECT sum(octet_length(data_url)) FROM flow_input_images WHERE flow_id=%s", (flow_id,),
        )
        return bool(size and size > 8 * 1024 * 1024)

    def images_for(self, flow_id: int, text: str) -> list[str]:
        refs = re.findall(r"^image:[a-f0-9]{64}$", text, re.MULTILINE)
        if not refs:
            return []
        return [row["data_url"] for row in self._db.all(
            "SELECT data_url FROM flow_input_images WHERE flow_id=%s AND ref=ANY(%s) ORDER BY array_position(%s,ref)",
            (flow_id, refs, refs),
        )]

    def first_turn(self, flow_id: int) -> TurnContext | None:
        """A deferred start can move to a new Attempt before any INITIAL exists."""
        saved = self._db.scalar(
            "SELECT metadata->>'turn' FROM console_activity WHERE flow_id=%s AND source='flow' AND kind='created'"
            " AND NOT EXISTS (SELECT FROM jobs WHERE flow_id=%s AND kind='initial')",
            (flow_id, flow_id),
        )
        return TurnContext.model_validate_json(saved) if saved else None

    def previous(self, flow_id: int, request_id: str) -> tuple[str, TurnContext | None] | None:
        row = self._db.one(
            "SELECT body,metadata->>'turn' AS turn FROM console_activity WHERE flow_id=%s AND source='agent_task' AND key=%s"
            " ORDER BY version DESC LIMIT 1", (flow_id, f"agent_task:{request_id}"),
        )
        if row is not None:
            return row["body"], TurnContext.model_validate_json(row["turn"]) if row["turn"] else None
        # A legacy request may be identified only by its original job payload.
        body = self._db.scalar(
            "SELECT payload->>'instruction' FROM jobs WHERE flow_id=%s AND "
            "COALESCE(payload->>'agent_task_request_id',payload->>'console_request_id')=%s ORDER BY id LIMIT 1",
            (flow_id, request_id),
        )
        return (body, None) if body is not None else None

    def record(self, flow: Flow, request_id: str, instruction: str, turn: TurnContext | None = None) -> None:
        now = self._db.now()
        ActivityStore(self._db).append(flow.id, Observation(
            key=f"agent_task:{request_id}", source="agent_task", kind="message",
            attempt_id=flow.current_attempt_id, author=turn.source if turn else "user", body=instruction,
            occurred_at=now, updated_at=now,
            metadata={"attempt_id": flow.current_attempt_id, **({"turn": turn.model_dump_json()} if turn else {})},
        ))
