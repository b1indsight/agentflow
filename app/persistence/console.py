"""Console display state, pagination cursors, and opaque file links."""

import base64
import hashlib
import json
import re
import shlex
from collections.abc import Mapping, Sequence
from uuid import uuid4

from pydantic import BaseModel

from app.contracts.console import (
    BaselineWait,
    ConsoleFailure,
    DependencyBlock,
    FlowDetail,
    FlowPage,
    FlowSummary,
    JobPage,
    JobSummary,
    Phase,
    RepositoryPage,
    SchedulingAlert,
    SourceStatus,
    StartWait,
)
from app.domain.models import Flow, WorkspaceBinding
from app.domain.prerequisites import BaselineRequest, Prerequisites, cycle_dependents
from app.domain.scheduling.policy import evaluate
from app.github.text import visible_text
from app.persistence.assignments import AssignmentStore
from app.persistence.console_page import Cursor, slice_page, source_statuses
from app.persistence.console_schema import JOB_ERROR_CODE
from app.persistence.database import Database, Repository, Row, required, stored_job_kind
from app.persistence.flows import FlowReadScope, FlowStore

PHASES: tuple[Phase, ...] = ("queued", "running", "review", "blocked", "archived")
_REPO = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


class PageCursor(Cursor):
    """Scope and upper-ID watermark bind keyset continuation to one query."""

    scope: str
    after: int
    ceiling: int

    @classmethod
    def for_scope(cls, token: str, scope: str, *other_scopes: str) -> "PageCursor":
        result = cls.decode(token)
        if result.scope not in (scope, *other_scopes) or not 0 <= result.after <= result.ceiling:
            raise ConsoleFailure("cursor_invalid")
        return result


def _scope(*values: object) -> str:
    return hashlib.sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()


def _filters(q: str) -> tuple[str, list[object]]:
    """Parse the documented search subset without silently broadening invalid queries."""
    clauses = ["TRUE"]
    values: list[object] = []
    seen = set()
    try:
        for token in shlex.split(q, posix=False):
            literal = token.startswith('"') and token.endswith('"')
            if ":" not in token or literal:
                token = token.strip('"')
                clauses.append(
                    "lower(concat_ws(' ',coalesce(facts->>'task_title',title,facts->>'delivery_title'),flow_id,facts->>'issue_number',"
                    "facts->>'pr_number',facts->>'repo')) LIKE %s ESCAPE '\\'"
                )
                values.append(
                    "%"
                    + token.lower().replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                    + "%"
                )
                continue
            name, value = token.split(":", 1)
            name, value = name.lower(), value.strip('"')
            if name in seen or not value:
                raise ValueError("repeated or empty qualifier")
            seen.add(name)
            if name == "repo" and _REPO.fullmatch(value):
                clauses.append("lower(facts->>'repo')=%s")
                values.append(value.lower())
            elif name == "is" and value == "needs-input":
                clauses.append("facts->>'finish_reason'='needs_input'")
            elif name == "is" and value in ("active", "archived"):
                clauses.append(
                    "facts->>'lifecycle'<>'archived'"
                    if value == "active"
                    else "facts->>'phase'='archived'"
                )
            elif name == "status" and value in PHASES:
                clauses.append("facts->>'phase'=%s")
                values.append(value)
            elif (
                name in ("issue", "pr")
                and value.isascii()
                and value.isdecimal()
                and 0 < int(value) < 2**31
            ):
                clauses.append("(facts->>%s)::bigint=%s")
                values.extend((name + "_number", int(value)))
            else:
                raise ValueError("unknown qualifier")
    except ValueError as error:
        raise ConsoleFailure("search_invalid", 422) from error
    return " AND ".join(clauses), values


_SUMMARY_FACT_FIELDS = tuple(
    field for field in FlowSummary.model_fields
    if field not in {
        "id", "repo", "issue_number", "issue_url", "title",
        "pr_number", "pr_url", "worker_historical", "state_version",
    }
)


_TITLE_FIELDS = (
    "c.facts->>'task_title' AS task_title,c.title AS issue_title,c.facts->>'delivery_title' AS delivery_title"
)


def _display_title(row: Row) -> str | None:
    if row["task_title"] is not None:
        return row["task_title"]
    if row["issue_title"] is not None:
        return visible_text(row["issue_title"], kind="plain")
    return row["delivery_title"]


def _summary(row: Row) -> FlowSummary:
    facts = row["facts"]
    repo, issue, pr = facts["repo"], facts["issue_number"], facts["pr_number"]
    # Repository identities originate in GitHub, but validate again before producing links.
    if not isinstance(repo, str) or not _REPO.fullmatch(repo):
        raise ConsoleFailure("repository_identity_invalid", 503)
    return FlowSummary.model_validate({
        **{field: facts[field] for field in _SUMMARY_FACT_FIELDS if field in facts},
        "id": row["flow_id"],
        "repo": repo,
        "issue_number": issue,
        "issue_url": f"https://github.com/{repo}/issues/{issue}" if issue is not None else None,
        "title": _display_title(row),
        "pr_number": pr,
        "pr_url": f"https://github.com/{repo}/pull/{pr}" if pr else None,
        "worker_historical": bool(facts["worker_historical"]),
        "state_version": row["state_version"],
        "finish_preview": visible_text(facts["finish_preview"], kind="plain") if facts.get("finish_preview") else None,
    })


_KIND_LABELS = {"initial": "初始化", "ask": "准备", "coding": "编码", "archive": "归档"}


def _wait_reason(wait: StartWait) -> str:
    labels = {
        "execution_blocked": "执行受阻", "pr_closed": "PR 未合并已关闭", "abandoned": "已放弃",
        "unavailable": "不可用", "missing_evidence": "缺少成功证据", "checking": "正在核验",
        "branch_missing": "找不到目标分支", "missing_merge": "目标分支缺少合并提交",
        "verification_unavailable": "暂时无法核验目标分支",
    }
    reasons = [f"#{key} 未完成" for key in wait.pending]
    reasons.extend(f"#{item.flow_id} {labels[item.reason]}" for item in wait.blocked)
    if baseline := wait.baseline:
        reasons.append(labels[baseline.reason] + "".join(f" #{i}" for i in baseline.missing_flow_ids))
    return "等待启动依赖 · " + "，".join(reasons)


def _explanation(facts: Row) -> tuple[str, str]:
    """Explain current blockers, without exposing errors or promising retry eligibility."""
    if facts["history_only"]:
        return "历史记录 · 只读", "仅展示升级前已保存的记录。"
    if facts["lifecycle"] == "archived":
        outcome = "成功" if facts["archive_reason"] == "succeeded" else "废弃"
        return f"本次执行已归档 · {outcome}", "如需继续，请重新开工；不会重开历史 PR"
    if facts["lifecycle"] == "finalizing":
        return "正在结束本次执行，尚未归档", "等待停止确认、结果对账和工作区处置完成；不会继续编码"
    kind = facts["diagnostic_kind"]
    label = _KIND_LABELS.get(kind, "任务")
    job = f"任务 #{facts['diagnostic_job_id']}（{label}）"
    if facts["effect_failed"]:
        return (f"{job}的 GitHub 写入失败，结果尚未应用",
                "核对远端写入结果与权限，排除故障后由运维核验是否允许重试；不要重复执行编码")
    if facts["result_pending"]:
        return (
            (f"{job}的结果校验暂时失败，已安排重试",
             "等待 Control 按退避计划自动重试校验；持续失败时检查 GitHub 权限与可用性")
            if facts["verification_retry"]
            else (f"{job}的结果已收到，尚未完成校验与应用",
                  "等待 Control 完成结果校验与应用及相关 GitHub 写入")
        )
    state = facts["diagnostic_state"]
    if state == "failed":
        return f"{job}：{label}失败", (
            "检查执行记录；归档只能在原 Worker 与执行状态确认安全后由运维重试"
            if kind == "archive"
            else "检查执行记录与恢复状态，排除故障后由运维核验是否允许重试"
        )
    if state == "running":
        if facts["recovering"]:
            return (f"{job}：{label}执行状态待确认",
                    "等待原 Worker 恢复连接并确认执行或结果；不能强制释放绑定或启动重复执行")
        if not facts["execution_started"]:
            return (
                (f"{job}准备失败，已安排重试", "等待 Control 按退避计划自动重试准备；持续失败时检查执行记录")
                if facts["preparation_retry"]
                else (f"{job}等待 Worker 确认开始", "等待 Worker 确认执行；未收到开始确认不代表可以安全重派")
            )
        return f"{job}：{label}正在执行", "等待 Worker 返回执行结果"
    if state == "queued":
        if kind == "archive":
            return f"{job}等待原 Worker 接收", "等待原 Worker 在线且无未确认执行，再接收归档任务"
        if facts["worker_id"] is None or facts["worker_historical"]:
            return f"{job}等待分配 Worker", "等待可用 Worker 接收任务"
        return f"{job}等待绑定的 Worker 接收", "等待该 Worker 可接收任务并完成派发"
    if facts["delivery_state"] == "merged":
        return "PR 已合并，收尾尚未完成", "检查归档执行记录与原 Worker 绑定，排除阻碍后重试收尾"
    if facts["phase"] == "review":
        if facts["action"] == "awaiting_input":
            match facts.get("finish_reason"):
                case "needs_input":
                    return "需你回复", "请查看本轮问题，在会话中回复以继续"
                case "waiting_flow":
                    return "等待 Flow", "本轮预期由 Flow 的后续消息触发继续执行"
                case "delivered":
                    return "已交付，无需回复", "可在会话中查看完整结果"
                case _:
                    return "编码已暂停", "有新内容时可在会话中继续编码"
        return ("PR 已打开，当前没有待执行任务", "等待 GitHub 审核或人工合并；新修订请求会触发后续任务")
    if facts["phase"] == "queued":
        return "尚未绑定可用执行资源", "检查任务排队与 Worker 可用状态"
    return "当前没有可确认的执行进展", "刷新详情并检查执行记录；不根据阶段推断执行进度"


def _page_position(
    cursor: str | None, scope: str, ceiling: int, *other_scopes: str,
) -> tuple[PageCursor, int]:
    position = (
        PageCursor.for_scope(cursor, scope, *other_scopes)
        if cursor
        else PageCursor(scope=scope, after=ceiling, ceiling=ceiling)
    )
    return position, position.after if cursor else position.ceiling + 1


class ConsoleStore(Repository):
    """Own console display state without changing execution or making network calls."""

    def __init__(
        self, db: Database, *, baseline_failures: Mapping[BaselineRequest, tuple[float, BaselineWait]] | None = None,
    ) -> None:
        super().__init__(db)
        self._baseline_failures = baseline_failures if baseline_failures is not None else {}

    def _add_waits(self, items: Sequence[FlowSummary]) -> None:
        """Enrich only the requested page, inside its authorization and pagination snapshot."""
        snapshot = AssignmentStore(self._db).scheduling_snapshot([
            item.id for item in items if not item.history_only and item.phase != "archived"
        ])
        statuses = evaluate(snapshot)
        for item in items:
            if item.id in statuses:
                item.scheduling = statuses[item.id].summary
        ids = [item.id for item in items if item.depends_on and item.phase == "queued"]
        if not ids:
            return
        flows = FlowStore(self._db)
        active = {flow.id: flow for flow in flows.start_candidates(ids)}
        if not active:
            return
        affected = cycle_dependents(active)
        evidence = flows.upstream_evidence({key for i in ids if i in active for key in active[i].depends_on})
        now = self._db.now().timestamp()
        for item in items:
            flow = active.get(item.id)
            if flow is None:
                continue
            facts = Prerequisites.evaluate(flow, evidence)
            wait = StartWait(
                pending=[i for i in facts.pending if i not in affected],
                blocked=[DependencyBlock(flow_id=i, reason=facts.blocked.get(i, "unavailable"))
                         for i in flow.depends_on if i in facts.blocked or i in affected],
            )
            if facts.ready:
                cached = self._baseline_failures.get(facts.baseline_request(flow))
                if cached and cached[0] > now:
                    wait.baseline = cached[1].model_copy(deep=True)
                else:
                    wait.baseline = BaselineWait(reason="checking")
            item.action = "waiting_dependencies"
            item.start_wait = wait
            item.scheduling = None

    def _filter_related_flows(self, items: Sequence[FlowSummary], scope: FlowReadScope) -> None:
        """A grant for a Flow does not include its children or upstream dependencies."""
        visible = {item.id for item in items}
        related = {i for item in items for i in (*item.child_flow_ids, *item.depends_on)} - visible
        if related:
            visible.update(row["id"] for row in self._db.all(
                f"SELECT id FROM flows WHERE id=ANY(%s::bigint[]) AND {scope.predicate}",
                (list(related), *scope.params),
            ))
        for item in items:
            item.child_flow_ids = [i for i in item.child_flow_ids if i in visible]
            item.depends_on = [i for i in item.depends_on if i in visible]
            if wait := item.start_wait:
                wait.pending = [i for i in wait.pending if i in visible]
                wait.blocked = [block for block in wait.blocked if block.flow_id in visible]
                if wait.baseline:
                    wait.baseline.missing_flow_ids = [i for i in wait.baseline.missing_flow_ids if i in visible]

    def flows(
        self, *, q: str = "", phase: Phase | None = None, cursor: str | None = None, limit: int = 50,
        read_scope: FlowReadScope | None = None,
    ) -> FlowPage:
        """Intersect board filters with the caller's scope. Management queries omit it."""
        where, values = _filters(q)
        visibility = "TRUE"
        params: tuple[object, ...] = ()
        if read_scope is not None:
            visibility = f"flow_id IN (SELECT id FROM flows WHERE {read_scope.predicate})"
            params = read_scope.params
            where = f"{where} AND {visibility}"
            values.extend(params)
        scope = _scope("flows", q, phase, *params)
        with self._db.read_snapshot() as tx:
            counts = {key: 0 for key in PHASES}
            for row in tx.all(
                f"SELECT facts->>'phase' AS phase,count(*) AS total FROM console_flows WHERE {where} GROUP BY 1",
                values,
            ):
                counts[row["phase"]] = row["total"]
            ceiling = int(tx.scalar(f"SELECT coalesce(max(flow_id),0) FROM console_flows WHERE {visibility}", params))
            # A column can continue the mixed first page at the same ID watermark.
            position, upper = _page_position(cursor, scope, ceiling, _scope("flows", q, None, *params))
            column = " AND facts->>'phase'=%s" if phase else ""
            rows = tx.all(
                "SELECT flow_id,facts-'delivery_body'-'delivery_title' AS facts,"
                f"{_TITLE_FIELDS},state_version"
                f" FROM console_flows c WHERE {where}{column} AND flow_id<=%s AND flow_id<%s"
                " ORDER BY flow_id DESC LIMIT %s",
                (*values, *((phase,) if phase else ()), position.ceiling, upper, limit + 1),
            )
            page, more = slice_page(rows, limit)
            items = [_summary(row) for row in page]
            board = self.using(tx)
            board._add_waits(items)
            if read_scope is not None:
                board._filter_related_flows(items, read_scope)
            elif items:
                alerts = {row["flow_id"] for row in tx.all(
                    "SELECT w.flow_id FROM scheduling_waits w JOIN jobs j ON j.id=w.job_id"
                    " WHERE w.alert_id IS NOT NULL AND w.flow_id=ANY(%s) AND j.state='queued'"
                    " AND j.attempt=w.dispatch_attempt",
                    ([item.id for item in items],),
                )}
                for item in items:
                    item.scheduling_blocked = item.id in alerts
        return FlowPage(
            items=items,
            counts=counts,
            has_more=more,
            next_cursor=PageCursor(scope=scope, after=page[-1]["flow_id"], ceiling=position.ceiling).encode()
            if more else None,
        )

    def titles(self, ids: list[int]) -> dict[int, str]:
        """Use the same title precedence as the board without loading task bodies."""
        rows = self._db.all(
            f"SELECT flow_id,{_TITLE_FIELDS} FROM console_flows c WHERE flow_id=ANY(%s)", (ids,),
        )
        return {row["flow_id"]: title for row in rows if (title := _display_title(row))}

    def detail(self, flow_id: int) -> FlowDetail:
        with self._db.read_snapshot() as tx:
            return self.using(tx)._detail(flow_id)

    def _detail(self, flow_id: int) -> FlowDetail:
        row = self._db.one(
            "SELECT c.flow_id,c.facts-'delivery_body'-'delivery_title' AS facts,"
            f"{_TITLE_FIELDS},"
            "c.state_version,f.task_content,a.coding_agent,"
            " (SELECT CASE WHEN counts.added IS NOT NULL THEN to_jsonb(counts) END FROM jobs j"
            " CROSS JOIN LATERAL jsonb_to_record(NULLIF(j.result_payload#>'{terminal,result,workspace_diff}',"
            " 'null'::jsonb)) AS counts(added bigint, deleted bigint, modified bigint)"
            " JOIN flow_executions x ON x.flow_id=j.flow_id"
            " AND (x.worker_id,x.workspace,x.generation)=(j.assigned_worker_id,j.workspace,j.generation)"
            " WHERE NOT f.history_only AND j.attempt_id=f.current_attempt_id AND j.kind IN ('coding','revision')"
            " AND j.result_payload->>'source'='worker' ORDER BY j.id DESC LIMIT 1) AS workspace_diff"
            " FROM console_flows c JOIN flows f ON f.id=c.flow_id"
            " JOIN attempts a ON a.id=f.current_attempt_id WHERE c.flow_id=%s",
            (flow_id,),
        )
        if row is None:
            raise ConsoleFailure("flow_not_found", 404)
        facts = row["facts"]
        summary = _summary(row)
        self._add_waits([summary])
        if summary.start_wait:
            reason = _wait_reason(summary.start_wait)
            condition = "前置任务成功且目标分支包含全部合并提交后自动启动"
        else:
            reason, condition = _explanation(facts)
        if summary.action in ("initial:queued", "coding:queued", "revision:queued") and not summary.history_only:
            agent = row["coding_agent"] or "该 Worker 的默认 Agent"
            condition += f"；Worker 必须已授权使用 {agent}。"
        alert = self._db.one(
            "SELECT w.since,w.evidence FROM scheduling_waits w JOIN jobs j ON j.id=w.job_id"
            " WHERE w.flow_id=%s AND w.alert_id IS NOT NULL AND j.state='queued'"
            " AND j.attempt=w.dispatch_attempt AND j.attempt_id=%s", (flow_id, summary.current_attempt_id),
        )
        summary.scheduling_blocked = bool(alert)
        return FlowDetail(
            **summary.model_dump(),
            scheduling_alert=SchedulingAlert(
                since=alert["since"], slots=alert["evidence"],
                waiting_seconds=max(0, int((self._db.now() - alert["since"]).total_seconds())),
            ) if alert else None,
            current_attempt_coding_agent=row["coding_agent"],
            task_content=row["task_content"],
            workspace_diff=row["workspace_diff"],
            reason=reason,
            next_condition=condition,
            sources=self.sources(flow_id),
        )

    def sources(self, flow_id: int) -> list[SourceStatus]:
        return source_statuses(self._db, flow_id)

    def repos(self, *, cursor: str | None = None, limit: int = 100) -> RepositoryPage:
        # A name cursor is independently scoped and cannot be used as a Flow cursor.
        after = ""
        if cursor:
            try:
                after = base64.b64decode(cursor, altchars=b"-_", validate=True).decode()
                if not _REPO.fullmatch(after):
                    raise ValueError("invalid repository cursor")
            except (ValueError, UnicodeError) as error:
                raise ConsoleFailure("cursor_invalid") from error
        rows = self._db.all(
            "SELECT DISTINCT lower(facts->>'repo') AS repo FROM console_flows"
            " WHERE lower(facts->>'repo')>%s ORDER BY repo LIMIT %s",
            (after, limit + 1),
        )
        page, more = slice_page(rows, limit)
        items = [row["repo"] for row in page]
        return RepositoryPage(
            items=items, has_more=more,
            next_cursor=base64.urlsafe_b64encode(items[-1].encode()).decode() if more else None,
        )

    def jobs(self, flow_id: int, *, cursor: str | None = None, limit: int = 50) -> JobPage:
        self.detail(flow_id)
        scope = _scope("jobs", flow_id)
        with self._db.read_snapshot() as tx:
            high = int(tx.scalar("SELECT coalesce(max(id),0) FROM jobs WHERE flow_id=%s", (flow_id,)))
            position, upper = _page_position(cursor, scope, high)
            rows = tx.all(
                "SELECT id,flow_id,attempt_id,attempt,kind,"
                " state,assigned_worker_id AS worker_id,"
                " (SELECT coding_agent FROM attempts a WHERE a.id=j.attempt_id"
                " AND j.budget IS NULL AND j.kind IN ('ask','coding','revision')) AS coding_agent,"
                "started_at,updated_at,created_at,CASE WHEN state IN ('succeeded','failed')"
                " THEN updated_at ELSE NULL END AS finished_at,"
                f" {JOB_ERROR_CODE} AS error_code FROM jobs j"
                " WHERE flow_id=%s AND id<=%s AND id<%s ORDER BY id DESC LIMIT %s",
                (flow_id, position.ceiling, upper, limit + 1),
            )
        page, more = slice_page(rows, limit)
        return JobPage(
            items=[JobSummary.model_validate({**row, "kind": stored_job_kind(row["kind"])}) for row in page],
            has_more=more,
            next_cursor=PageCursor(scope=scope, after=page[-1]["id"], ceiling=position.ceiling).encode()
            if more else None,
        )

    def request_sync(self, flow_id: int, *, active_only: bool = True) -> None:
        """Queue background reads; explicit refresh also retries earlier file registrations."""
        with self._db.transaction() as tx:
            queued = tx.one(
                "SELECT console_enqueue(flow_id) FROM console_flows WHERE flow_id=%s AND NOT (facts->>'history_only')::boolean"
                + (" AND facts->>'lifecycle'<>'archived'" if active_only else ""),
                (flow_id,),
            )
            if not active_only and queued is not None:
                # console_enqueue holds the publication lock before this source lock.
                # Retire any old claim so a late EOF cannot overwrite the restart.
                tx.exec(
                    "UPDATE console_sync SET cursor=NULL,claim_token=NULL,claim_until=NULL,"
                    "dirty=FALSE,failures=0,next_at=now(),status='pending' WHERE flow_id=%s AND source='worker'",
                    (flow_id,),
                )

    def rebuild(self, flow_id: int) -> None:
        """Recompute from canonical facts; never replay or fabricate missing historical events."""
        self._db.exec("SELECT console_refresh(%s,TRUE)", (flow_id,))


class FileOwner(BaseModel):
    artifact: bool = False
    snapshot: bool = False
    installation_id: int
    attempt_id: int
    binding: WorkspaceBinding

    def same_assignment(self, other: "FileOwner") -> bool:
        """Storage format does not change who may grant or revoke a reference."""
        return (self.binding == other.binding and self.installation_id == other.installation_id
                and self.attempt_id == other.attempt_id)


class FileLink(BaseModel):
    owner: FileOwner | None = None
    link_id: str
    worker_id: str
    file_id: str


class FileLinkStore(Repository):
    """Map public link IDs to authenticated worker identities and private handles."""

    def register(self, worker_id: str, file_id: str, owner: FileOwner | None = None) -> FileLink:
        return required(self._db.one(
            "INSERT INTO worker_file_links(link_id,worker_id,file_id,owner) VALUES (%s,%s,%s,%s::jsonb)"
            " ON CONFLICT(worker_id,file_id) DO UPDATE SET file_id=EXCLUDED.file_id"
            " RETURNING link_id,worker_id,file_id,owner",
            (uuid4().hex, worker_id, file_id, owner.model_dump_json() if owner else None), model=FileLink,
        ))

    def get(self, link_id: str) -> FileLink | None:
        return self._db.one(
            "SELECT link_id,worker_id,file_id,owner FROM worker_file_links WHERE link_id=%s",
            (link_id,), model=FileLink,
        )

    def grant(self, link_id: str, target: Flow) -> None:
        self._db.exec(
            "INSERT INTO worker_file_grants(link_id,target_flow_id,target_repo,target_attempt_id)"
            " VALUES (%s,%s,%s,%s) ON CONFLICT(link_id,target_flow_id) DO UPDATE"
            " SET target_repo=EXCLUDED.target_repo,target_attempt_id=EXCLUDED.target_attempt_id",
            (link_id, target.id, target.repo, target.required_attempt_id),
        )

    def revoke(self, link_id: str, target_id: int) -> None:
        self._db.exec("DELETE FROM worker_file_grants WHERE link_id=%s AND target_flow_id=%s",
                      (link_id, target_id))

    def granted(self, link_id: str, caller: Flow) -> bool:
        return self._db.exists(
            "SELECT 1 FROM worker_file_grants WHERE link_id=%s AND target_flow_id=%s"
            " AND target_repo=%s AND target_attempt_id=%s",
            (link_id, caller.id, caller.repo, caller.required_attempt_id),
        )
