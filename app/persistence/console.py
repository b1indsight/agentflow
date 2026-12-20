"""Console display state, pagination cursors, and opaque file links."""

import base64
import hashlib
import json
import re
import shlex
from collections.abc import Callable
from typing import Self
from uuid import uuid4

from pydantic import BaseModel, ConfigDict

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
    SourceStatus,
    StartWait,
)
from app.persistence.database import Database, Repository, Row, required, stored_job_kind
from app.persistence.starts import PendingStart, StartStore, start_order

PHASES: tuple[Phase, ...] = ("queued", "running", "review", "blocked", "archived")
_REPO = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


class Cursor(BaseModel):
    """Encode strict JSON models as URL-safe Base64 tokens."""

    model_config = ConfigDict(extra="forbid", strict=True)

    def encode(self) -> str:
        return base64.urlsafe_b64encode(self.model_dump_json().encode()).decode()

    @classmethod
    def decode(cls, token: str) -> Self:
        try:
            return cls.model_validate_json(base64.b64decode(token, altchars=b"-_", validate=True))
        except ValueError:
            raise ConsoleFailure("cursor_invalid") from None


def resolve_snapshot(
    head_version: int,
    snapshot: int | None,
    cursor_snapshot: int | None,
    *,
    pin_snapshot: bool = True,
    since: int | None = None,
) -> int:
    if cursor_snapshot is not None and pin_snapshot:
        if snapshot is not None and snapshot != cursor_snapshot:
            raise ConsoleFailure("cursor_invalid")
        snapshot = cursor_snapshot
    resolved = head_version if snapshot is None else snapshot
    if not 0 <= resolved <= head_version or (since is not None and not 0 <= since <= resolved):
        raise ConsoleFailure("snapshot_invalid")
    return resolved


def slice_page[T](rows: list[T], limit: int) -> tuple[list[T], bool]:
    """Split a ``limit + 1`` lookahead query into the visible page and ``has_more`` flag."""
    return rows[:limit], len(rows) > limit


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
        "title": row["title"],
        "pr_number": pr,
        "pr_url": f"https://github.com/{repo}/pull/{pr}" if pr else None,
        "worker_historical": bool(facts["worker_historical"]),
        "state_version": row["state_version"],
    })


_KIND_LABELS = {"initial": "初始化", "ask": "准备", "coding": "编码", "archive": "归档"}


def _explanation(facts: Row) -> tuple[str, str]:
    """Explain current blockers, without exposing errors or promising retry eligibility."""
    if facts["history_only"]:
        return "历史记录 · 只读", "仅展示升级前已保存的记录。"
    if facts["lifecycle"] == "archived":
        outcome = "成功" if facts["archive_reason"] == "succeeded" else "废弃"
        return f"本次执行已归档 · {outcome}", "如需继续，请重新开工；不会重开历史 PR"
    if facts["lifecycle"] == "finalizing":
        return "正在结束本次执行，尚未归档", "等待停止确认、结果对账和工作区处置完成；不会继续编码"
    if wait := facts.get("start_wait"):
        labels = {
            "execution_blocked": "执行受阻", "pr_closed": "PR 未合并已关闭", "abandoned": "已放弃",
            "unavailable": "不可用", "missing_evidence": "缺少成功证据", "checking": "正在核验",
            "branch_missing": "找不到目标分支", "missing_merge": "目标分支缺少合并提交",
            "verification_unavailable": "暂时无法核验目标分支",
        }
        reasons = [f"#{item} 未完成" for item in wait["pending"]]
        reasons.extend(f"#{item['flow_id']} {labels[item['reason']]}" for item in wait["blocked"])
        if baseline := wait["baseline"]:
            reasons.append(labels[baseline["reason"]] + "".join(f" #{i}" for i in baseline["missing_flow_ids"]))
        return "等待启动依赖 · " + "，".join(reasons), "前置任务成功且目标分支包含全部合并提交后自动启动"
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
            return (
                ("编码已暂停，未创建 PR", "有新内容时继续编码，也可以直接归档；不要求回复")
                if facts["pr_number"] is None
                else ("编码已暂停，等待补充输入", "有新内容时继续编码，也可以等待人工处理；不要求回复")
            )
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

    def __init__(self, db: Database, *, baseline_wait: Callable[[PendingStart], BaselineWait | None] | None = None):
        super().__init__(db)
        self._baseline_wait = baseline_wait

    def _add_start_waits(self, rows: list[Row]) -> None:
        ids = [row["flow_id"] for row in rows if row["facts"].get("depends_on") and row["facts"]["phase"] == "queued"]
        if not ids:
            return
        nodes = StartStore(self._db).snapshot(ids)
        _, affected = start_order(nodes)
        for row in rows:
            node = nodes.get(row["flow_id"])
            if node is None:
                continue
            facts = node.facts
            wait = StartWait(
                pending=[key for key in facts.pending if key not in affected],
                blocked=[DependencyBlock(flow_id=key, reason=facts.blocked.get(key, "unavailable"))
                         for key in facts.evidence if key in facts.blocked or key in affected],
            )
            if facts.ready:
                cached = self._baseline_wait(node) if facts.merges and self._baseline_wait else None
                wait.baseline = cached or BaselineWait(reason="checking")
            row["facts"].update(action="waiting_dependencies", depends_on=list(facts.evidence),
                                start_wait=wait.model_dump())

    def flows(
        self, *, q: str = "", phase: Phase | None = None, cursor: str | None = None, limit: int = 50,
        repo_scope: str | None = None,
    ) -> FlowPage:
        """Intersect board filters with a trusted repository, independently of user input."""
        where, values = _filters(q)
        repo_where, repo_values = (
            ("lower(facts->>'repo')=%s", (repo_scope.lower(),))
            if repo_scope is not None
            else ("TRUE", ())
        )
        if repo_values:
            where = f"{where} AND {repo_where}"
            values.extend(repo_values)
        scope = _scope("flows", q, phase, *repo_values)
        with self._db.read_snapshot() as tx:
            counts = {key: 0 for key in PHASES}
            for row in tx.all(
                f"SELECT facts->>'phase' AS phase,count(*) AS total FROM console_flows WHERE {where} GROUP BY 1",
                values,
            ):
                counts[row["phase"]] = row["total"]
            ceiling = int(tx.scalar(f"SELECT coalesce(max(flow_id),0) FROM console_flows WHERE {repo_where}", repo_values))
            # A column can continue the mixed first page at the same ID watermark.
            position, upper = _page_position(cursor, scope, ceiling, _scope("flows", q, None, *repo_values))
            column = " AND facts->>'phase'=%s" if phase else ""
            rows = tx.all(
                "SELECT flow_id,facts-'delivery_body'-'delivery_title' AS facts,"
                "coalesce(facts->>'task_title',title,facts->>'delivery_title') AS title,state_version"
                f" FROM console_flows WHERE {where}{column} AND flow_id<=%s AND flow_id<%s"
                " ORDER BY flow_id DESC LIMIT %s",
                (*values, *((phase,) if phase else ()), position.ceiling, upper, limit + 1),
            )
            page, more = slice_page(rows, limit)
            self.using(tx)._add_start_waits(page)
        return FlowPage(
            items=[_summary(row) for row in page],
            counts=counts,
            has_more=more,
            next_cursor=PageCursor(scope=scope, after=page[-1]["flow_id"], ceiling=position.ceiling).encode()
            if more else None,
        )

    def detail(self, flow_id: int) -> FlowDetail:
        with self._db.read_snapshot() as tx:
            return self.using(tx)._detail(flow_id)

    def _detail(self, flow_id: int) -> FlowDetail:
        row = self._db.one(
            "SELECT c.flow_id,c.facts-'delivery_body'-'delivery_title' AS facts,"
            "coalesce(c.facts->>'task_title',c.title,c.facts->>'delivery_title') AS title,"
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
        self._add_start_waits([row])
        facts = row["facts"]
        reason, condition = _explanation(facts)
        if facts["action"] in ("initial:queued", "coding:queued", "revision:queued") and not facts["history_only"]:
            agent = row["coding_agent"] or "该 Worker 的默认 Agent"
            condition += f"；Worker 必须已授权使用 {agent}。"
        return FlowDetail(
            **_summary(row).model_dump(),
            current_attempt_coding_agent=row["coding_agent"],
            task_content=row["task_content"],
            workspace_diff=row["workspace_diff"],
            reason=reason,
            next_condition=condition,
            sources=self.sources(flow_id),
        )

    def sources(self, flow_id: int) -> list[SourceStatus]:
        """Summarize all child connections without hiding coverage behind a row limit."""
        # Worker children describe historical coverage, not current connection health.
        # Keep their gaps in the status, but let the root own freshness/current errors.
        return self._db.all(
            "WITH grouped AS (SELECT split_part(source,':',1) AS source,"
            " CASE WHEN bool_or(status='unavailable') THEN 'unavailable'"
            " WHEN bool_or(status='syncing') THEN 'syncing'"
            " WHEN bool_or(pending) THEN 'pending'"
            " WHEN bool_or(status='partial') THEN 'partial' ELSE 'available' END AS status,"
            " coalesce(min(reason) FILTER (WHERE source='worker' AND status='unavailable'),"
            " min(reason)) AS reason,"
            " CASE WHEN split_part(source,':',1)='worker'"
            " THEN min(last_success_at) FILTER (WHERE source='worker')"
            " ELSE min(last_success_at) END AS last_success_at"
            " FROM console_sync WHERE flow_id=%s GROUP BY split_part(source,':',1))"
            " SELECT source,status,reason,last_success_at,"
            " coalesce((SELECT jsonb_agg(DISTINCT limitation) FROM console_sync child,"
            " jsonb_array_elements_text(child.limitations) limitation WHERE child.flow_id=%s"
            " AND split_part(child.source,':',1)=grouped.source),'[]') AS limitations"
            " FROM grouped ORDER BY source",
            (flow_id, flow_id), model=SourceStatus,
        )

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
                "SELECT id,flow_id,attempt_id,attempt,kind,state,assigned_worker_id AS worker_id,"
                " (SELECT coding_agent FROM attempts a WHERE a.id=jobs.attempt_id"
                " AND jobs.kind IN ('ask','coding','revision')) AS coding_agent,"
                "started_at,updated_at,created_at,CASE WHEN state IN ('succeeded','failed')"
                " THEN updated_at ELSE NULL END AS finished_at,CASE WHEN last_error IS NOT NULL"
                " OR prepare_last_error IS NOT NULL OR verify_last_error IS NOT NULL"
                " THEN 'execution_error' ELSE NULL END AS error_code FROM jobs"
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


class FileLink(BaseModel):
    link_id: str
    worker_id: str
    file_id: str


class FileLinkStore(Repository):
    """Map public link IDs to authenticated worker identities and private handles."""

    def register(self, worker_id: str, file_id: str) -> FileLink:
        return required(self._db.one(
            "INSERT INTO worker_file_links(link_id,worker_id,file_id) VALUES (%s,%s,%s)"
            " ON CONFLICT(worker_id,file_id) DO UPDATE SET file_id=EXCLUDED.file_id"
            " RETURNING link_id,worker_id,file_id",
            (uuid4().hex, worker_id, file_id), model=FileLink,
        ))

    def get(self, link_id: str) -> FileLink | None:
        return self._db.one(
            "SELECT link_id,worker_id,file_id FROM worker_file_links WHERE link_id=%s",
            (link_id,), model=FileLink,
        )
