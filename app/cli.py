"""Admin CLI（typer）。见 docs/architecture/decisions.md §10-8。

serve：起 webhook 常驻进程；flows/show/cancel/retry：运维 flow。
"""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any

import typer
import uvicorn
from pydantic import ValidationError

from app import github
from app.domain.models import ArchiveReason, DeliveryState
from app.github import repositories as repo_api
from app.snapshot_cli import app as snapshot_app
from app.worker.cli import app as worker_app

if TYPE_CHECKING:
    from app.persistence.cancellation import CancellationStatus
    from app.persistence.diagnostics import FlowReplay
    from app.persistence.store import Store

app = typer.Typer(help="AgentFlow admin CLI")
app.add_typer(worker_app, name="worker")
flow_app = typer.Typer(help="flow 运维")
app.add_typer(flow_app, name="flow")
project_app = typer.Typer(help="Projects v2 运维")
app.add_typer(project_app, name="project")


inbox_app = typer.Typer(help="durable webhook 运维")
app.add_typer(inbox_app, name="inbox")
app.add_typer(snapshot_app, name="snapshot")


@inbox_app.command("status")
def inbox_status(
    limit: int = typer.Option(50, min=1, max=500),
    blocked: bool = typer.Option(False, "--blocked", help="Show only blocked receipts, oldest first."),
) -> None:
    """Show bounded delivery diagnostics without payload or authentication data."""

    with _store() as store:
        for item in store.webhooks.list(limit, blocked=blocked):
            typer.echo(f"{item.delivery_id} event={item.event_type} state={item.state} "
                       f"attempts={item.attempts} next={item.next_at.isoformat()} error={item.error_code or '-'}")


@inbox_app.command("retry")
def inbox_retry(delivery_id: str) -> None:
    """Requeue only a blocked receipt; never reset a live claim or completed event."""

    with _store() as store:
        if not store.webhooks.retry(delivery_id):
            typer.echo("delivery is not blocked or has no retained payload", err=True)
            raise typer.Exit(1)
    typer.echo(f"delivery {delivery_id} queued")


@project_app.command("check")
def project_check(repo: str) -> None:
    """只读校验已配置的组织 Project、Status 字段及选项。"""
    from app.controler.config import ServerSettings

    settings = ServerSettings()  # type: ignore[call-arg]
    config = settings.projects.get(repo.casefold())
    if config is None:
        typer.echo(f"{repo}: Projects disabled")
        return
    try:
        installation = github.GitHubApp(settings).installation(config.installation_id)
        target = asyncio.run(github.Project(installation, config).validate(github.Repository(installation, repo)))
    except github.GitHubError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(1) from None
    typer.echo(f"{repo}: {target.title} ({config.project_id}), Status={target.status_name} ({config.status_field_id})")


@project_app.command("status")
def project_status(repo: str, limit: int = typer.Option(100, min=1, max=1000)) -> None:
    """显示持久投影、期望/确认版本、退避和阻塞原因。"""

    with _store() as store:
        for row in store.projects.list_projections(repo=repo.casefold(), limit=limit):
            typer.echo(f"{row.repo}#{row.issue_number} flow={row.flow_id} project={row.project_id} "
                       f"item={row.item_id or '-'} {row.desired_status} "
                       f"version={row.synced_version}/{row.desired_version} blocked={row.blocked} "
                       f"next={row.next_at.isoformat()} error={row.last_error or '-'}")


@project_app.command("retry")
def project_retry(repo: str) -> None:
    """修复配置或远端条件后重新核对；不清除已知卡片或未确认的 add。"""

    with _store() as store:
        count = store.projects.retry(repo)
    typer.echo(f"{count} project projections scheduled for recheck")


@contextmanager
def _store() -> Iterator[Store]:
    from app.controler.config import ServerSettings
    from app.controler.workflow.service import FlowReadOnly
    from app.persistence.flows import FlowQuotaError, FlowQuotaExceeded
    from app.persistence.store import Store

    settings = ServerSettings()  # type: ignore[call-arg]
    store = Store(settings.database_url)
    store.init_db()
    try:
        yield store
    except FlowQuotaExceeded as error:
        typer.echo(f"{error}: global Flow limit reached, retry after a Flow is archived", err=True)
        raise typer.Exit(1) from None
    except (FlowReadOnly, FlowQuotaError) as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(1) from None
    finally:
        store.close()


@app.command()
def serve() -> None:
    """启动 webhook 常驻进程（uvicorn）。"""
    from app.controler.config import ServerSettings
    from app.controler.http.api import create_app
    from app.controler.runtime import ServerRuntime

    settings = ServerSettings()  # type: ignore[call-arg]
    uvicorn.run(
        create_app(ServerRuntime(settings)),
        host=settings.host,
        port=settings.port,
        log_level="info",
        log_config=None,  # Keep the runtime's sanitized handlers when Uvicorn initializes.
        timeout_graceful_shutdown=20,
    )


@app.command(help="按 ID 从大到小列出一页 Flow，下一页命令写入标准错误。")
def flows(
    active: Annotated[bool, typer.Option(help="只看未归档的 Flow")] = False,
    limit: Annotated[int, typer.Option(min=1, max=200, help="每页条数")] = 50,
    before_id: Annotated[int | None, typer.Option(min=1, max=2**63 - 1, help="只看 ID 小于此值的 Flow")] = None,
) -> None:
    """Mirror FlowStore.list_flows bounds before opening the database."""
    with _store() as store:
        page = store.flows.list_flows(active_only=active, limit=limit, before_id=before_id)
    for f in page.items:
        pr = f"PR#{f.pr_number}" if f.pr_number else "-"
        target = f"{f.repo}#{f.issue_number}" if f.issue_number is not None else f.repo
        mode = " [历史只读]" if f.history_only else ""
        typer.echo(f"[{f.id}] {target} {f.state:<10} {pr} cycles={f.revision_cycles}{mode}")
    if page.next_before_id is not None:
        flag = " --active" if active else ""
        typer.echo(f"agentflow flows{flag} --limit {limit} --before-id {page.next_before_id}", err=True)


@flow_app.command("quota")
def flow_quota(limit: Annotated[int | None, typer.Option(min=1, max=2147483647)] = None) -> None:
    """Show global unarchived Flow usage and optionally set the shared limit."""
    with _store() as store, store.transaction() as tx:
        if limit is not None:
            tx.flows.set_quota(limit)
        used, maximum = tx.flows.quota()
    typer.echo(f"unarchived={used} limit={maximum}")


@flow_app.command("create")
def flow_create(
    repo: str,
    base_branch: str | None = typer.Option(None, help="工作分支的来源，默认 main"),
    installation_id: int = typer.Option(..., min=1),
    issue_number: int | None = typer.Option(None, min=1),
    content: str | None = typer.Option(None),
    content_file: Annotated[Path | None, typer.Option(help="UTF-8 任务内容文件，- 表示 stdin")] = None,
) -> None:
    """从 Issue 或直接任务内容创建 Flow；不要求 webhook。"""
    from app.contracts.console import CreateFlowRequest
    from app.controler.config import ServerSettings
    from app.controler.workflow.creation import FlowService

    try:
        if content_file is not None:
            if content is not None:
                raise typer.BadParameter("provide only one of --content and --content-file")
            if str(content_file) == "-":
                content = sys.stdin.read(32769)
            else:
                with content_file.open(encoding="utf-8", newline="") as stream:
                    content = stream.read(32769)
        request = CreateFlowRequest(
            repo=repo, installation_id=installation_id, issue_number=issue_number, base_branch=base_branch,
            task_content=content,
        )
    except (OSError, UnicodeError) as error:
        raise typer.BadParameter("cannot read UTF-8 task content") from error
    except ValidationError as error:
        raise typer.BadParameter(error.errors(include_input=False)[0]["msg"]) from error
    settings = ServerSettings()  # type: ignore[call-arg]

    async def target() -> github.Repository:
        # Same read-only target checks as console/api.py; never hold a DB transaction over I/O.
        installation = github.GitHubApp(settings).installation(request.installation_id)
        repository = await repo_api.fetch_repository(installation, request.repo)
        if repository.archived:
            raise github.GitHubError(github.GitHubErrorKind.VALIDATION, "repository_archived")
        if request.issue_number is not None:
            await github.Issue(repository, request.issue_number).refetch()
        return repository

    try:
        repository = asyncio.run(target())
    except github.GitHubError as error:
        typer.echo(str(error), err=True)
        raise typer.Exit(1) from None
    with _store() as store:
        flow = FlowService(store.database).create_flow(
            repository.full_name, request.issue_number, request.installation_id,
            base_branch=request.base_branch, task_content=request.task_content,
        )
        if flow is None:
            typer.echo("an active Flow already exists for this Issue", err=True)
            raise typer.Exit(1)
        typer.echo(f"flow {flow.id} created (queued) for {flow.repo}")


@app.command("worker-token")
def worker_token(name: Annotated[str | None, typer.Option("--name")] = None) -> None:
    """Register a worker and print its token once."""
    if name is not None:
        if not name.strip() or not name.isprintable():
            raise typer.BadParameter("expected a nonempty printable name", param_hint="--name")
        name = name.strip()
    with _store() as store:
        typer.echo(store.workers.issue_token(name))


@app.command("worker-import")
def worker_import() -> None:
    """Import the legacy AGENTFLOW_WORKER_TOKENS mapping without replacing credentials."""
    from pydantic_settings import SettingsError

    from app.controler.config import WorkerImportSettings

    try:
        tokens = WorkerImportSettings().worker_tokens  # type: ignore[call-arg]
    except (ValidationError, SettingsError):
        typer.echo("invalid AGENTFLOW_WORKER_TOKENS mapping", err=True)
        raise typer.Exit(1) from None
    with _store() as store:
        try:
            store.workers.import_credentials({key: token.get_secret_value() for key, token in tokens.items()})
        except ValueError as error:
            typer.echo(str(error), err=True)
            raise typer.Exit(1) from None
    typer.echo(f"Imported {len(tokens)} worker identities")


@app.command("worker-drain")
def worker_drain(worker_id: str, undo: bool = typer.Option(False, "--undo")) -> None:
    """暂停给 worker 分配新 Flow；已有绑定继续收尾。"""
    with _store() as store:
        store.workers.drain(worker_id, not undo)
    typer.echo(f"{worker_id}: draining={not undo}")


@app.command()
def workers() -> None:
    """列出 worker 在线状态和当前 assignment。"""
    from app.controler.workflow.service import ControlService

    with _store() as store:
        typer.echo("WORKER\tSTATUS\tDRAINING\tEPOCH\tLAST_SEEN\tREASON\tNAME")
        for worker in ControlService(
            database=store.database,
        ).list_workers():
            typer.echo(
                f"{worker.worker_id}\t{worker.status.value}\t{worker.draining}\t"
                f"{(worker.connection_epoch or '-')[:8]}\t"
                f"{_age(worker.last_seen_at)}\t"
                f"{worker.last_disconnect_reason or '-'}\t{worker.name}"
            )
            bindings = {item.workspace: item for item in worker.executions}
            for workspace in worker.workspaces:
                binding = bindings.get(workspace.workspace)
                typer.echo(
                    f"  {workspace.workspace}\tgeneration={workspace.generation}"
                    f"\trepo={workspace.repository or '-'}"
                    f"\tjob={workspace.current_job_id or '-'}"
                    f"\tflow={binding.flow_id if binding else '-'}"
                )


def _age(value: datetime) -> str:
    seconds = max(0, int((datetime.now(UTC) - value).total_seconds()))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    return f"{seconds // 3600}h"


def _remaining(value: datetime | None) -> str:
    if value is None:
        return "-"
    return f"{max(0, int((value - datetime.now(UTC)).total_seconds()))}s"


def _print_settlement(status: CancellationStatus) -> None:
    """Display only scoped identifiers and typed diagnostic codes."""
    p = status.progress
    retry = (f"{p.retry_after_seconds}s" if p.retry_after_seconds else
             "on_reconnect" if "worker_offline" in p.blockers or "cleanup_failed" in p.blockers else "-")
    typer.echo(f"  attempt={p.attempt_id} outcome={p.outcome} stop={p.stop} workspace={p.workspace}"
               f" blockers={','.join(p.blockers) or '-'}")
    typer.echo(f"  requested={status.requested_at or '-'} worker={status.worker_id or '-'} job={status.job_id or '-'}"
               f" slot={status.slot or '-'} generation={status.generation or '-'} bound={status.bound_at or '-'}"
               f" request_id_hash={status.request or '-'} epoch={status.epoch or 'disconnected'}"
               f" last_observation={status.last_reason or '-'} observed={p.observed_at or '-'} retry={retry}")


@flow_app.command("show")
def flow_show(flow_id: int) -> None:
    from app.controler.workflow.archive import archive_progress
    from app.persistence.cancellation import cancellation_status

    with _store() as source_store, source_store.read_snapshot() as store:
        f = store.flows.get_flow(flow_id)
        if not f:
            raise typer.Exit(1)
        typer.echo(
            f"flow {f.id}\n  repo={f.repo} issue={f'#{f.issue_number}' if f.issue_number is not None else '-'} state={f.state}"
            f" outcome={f.archive_reason or '-'}"
            f" archived_at={f.archived_at or '-'}"
        )
        if f.history_only:
            typer.echo("  历史记录 · 只读")
        status = cancellation_status(store.database, f.id, f.required_attempt_id) if f.archive_reason else None
        if status:
            _print_settlement(status)
        if f.task_content is not None and not status:
            typer.echo(f"  task:\n{f.task_content}")
        execution = store.flows.get_flow_execution(f.id)
        delivery = store.attempts.get_delivery(f.id)
        if execution is not None and not status:
            typer.echo(
                f"  execution: worker={execution.worker_id} repo={f.repo}"
                f" workspace={execution.workspace} generation={execution.generation}"
                f" active={execution.released_at is None}"
            )
        if delivery is not None:
            typer.echo(
                f"  delivery: state={delivery.state} branch={delivery.branch}"
                f" pr={delivery.pr_number or '-'} head={delivery.head_sha or '-'}"
            )
            if delivery.state is DeliveryState.CLOSED:
                typer.echo(
                    "  closed: finalization or baseline reconciliation required;"
                    " reopening does not authorize work"
                )
        check = store.reconcile.get(f.id) if not status else None
        if check is not None:
            typer.echo(f"  reconcile: last={check.last_success_at or '-'} next={check.next_at}"
                       f" failures={check.failures} reason={check.last_error or '-'}")
        for source in (() if status else ("issue_comments", "pr_comments", "reviews", "threads", "ci")):
            observation = store.reconcile.feedback_get(f.id, source)
            if observation is not None:
                typer.echo(f"  feedback {source}: cursor={observation.cursor or '-'}"
                           f" last={observation.last_success_at or '-'} next={observation.next_at}"
                           f" failures={observation.failures} reason={observation.last_error or '-'}")
        for att in store.attempts.list_attempts(f.id):
            cur = " (current)" if att.id == f.current_attempt_id else ""
            typer.echo(
                f"  轮次{cur}: started={att.created_at}"
                f" cycles={att.revision_cycles}"
            )
        jobs = store.jobs.list_jobs(f.id)
        if not f.history_only and delivery is not None and delivery.state is DeliveryState.MERGED:
            typer.echo(f"  archive: {archive_progress(f, jobs)}")
        for job in jobs:
            recovery = _remaining(job.recovery_deadline)
            result = "received" if job.result_received_at is not None else "-"
            typer.echo(
                f"  job {job.id}: kind={job.kind} state={job.state} "
                f"worker={job.assigned_worker_id or '-'} recovery={recovery} result={result}"
            )
            if status:
                continue  # The settlement view exposes typed blockers, never provider errors or paths.
            if job.last_error:
                typer.echo(f"    error: {job.last_error}")
            if job.prepare_failures:
                typer.echo(f"    preparation: failures={job.prepare_failures}"
                           f" first={job.prepare_first_failed_at} next={job.prepare_next_at or '-'}"
                           f" reason={job.prepare_last_error or '-'}")
            if job.verify_next_at:
                typer.echo(f"    verification: failures={job.verify_failures} next={job.verify_next_at}"
                           f" reason={job.verify_last_error or '-'}")
            for effect in store.results.list_effects(job.id):
                if effect.state.value not in {"succeeded", "skipped"}:
                    typer.echo(
                        f"    effect {effect.effect_key}: {effect.state} "
                        f"next={effect.next_attempt_at.isoformat()} reason={effect.last_error or '-'}"
                    )


def _run_flow_action(flow_id: int, action: Callable[[Any, Any, Any], Any], *, catch_value_error: bool = False) -> Any:
    from app.controler.workflow.service import ControlService

    with _store() as store:
        flow = store.flows.get_flow(flow_id)
        if flow is None:
            raise typer.Exit(1)
        service = ControlService(database=store.database)
        try:
            return action(store, service, flow)
        except ValueError as error:
            if not catch_value_error:
                raise
            typer.echo(f"{error}; refresh with flow show {flow_id}", err=True)
            raise typer.Exit(1) from None


@flow_app.command("cancel")
def flow_cancel(flow_id: int, attempt: Annotated[int | None, typer.Option(min=1)] = None) -> None:
    """Request cancellation. Supply --attempt when retrying across a possible reopen."""
    from psycopg import Error as DatabaseError
    from psycopg_pool import PoolTimeout

    from app.controler.workflow.service import ControlService
    from app.persistence.cancellation import cancellation_status

    try:
        with _store() as store:
            flow = store.flows.get_flow(flow_id)
            if flow is None:
                raise typer.Exit(1)
            result = ControlService(database=store.database).cancel(flow, expected_attempt_id=attempt)
            status = cancellation_status(store.database, flow_id, result.attempt_id)
    except (DatabaseError, PoolTimeout, ValidationError):
        typer.echo("Unable to verify cancellation. Check database access and refresh Flow status.", err=True)
        raise typer.Exit(1) from None
    except ValueError:
        typer.echo(f"Cancellation rejected. Refresh with flow show {flow_id}", err=True)
        raise typer.Exit(1) from None
    if result.disposition == "stale" or not status:
        typer.echo(f"flow {flow_id} attempt={result.attempt_id} request=stale. Refresh with flow show {flow_id}", err=True)
        raise typer.Exit(1)
    p = status.progress
    typer.echo(f"flow {flow_id} attempt={result.attempt_id} request={result.disposition}"
               f" stop_pending={p.stop in ('pending', 'stopped', 'unknown')} workspace={p.workspace}")


@flow_app.command("retry")
def flow_retry(flow_id: int) -> None:
    """重试失败任务，或补发已核验修订中被明确拒绝的 GitHub 通知。"""
    _run_flow_action(flow_id, lambda _s, service, flow: service.retry(flow))
    typer.echo(f"retry requested for flow {flow_id}")


@flow_app.command("finish")
def flow_finish(flow_id: int, reason: ArchiveReason, summary: str = typer.Option("")) -> None:
    """结束 Flow；无 PR 的成功调查必须提供结论。"""
    _run_flow_action(
        flow_id,
        lambda _s, service, flow: service.finish(
            flow, reason=reason, summary=summary, expected_attempt_id=flow.required_attempt_id,
        ),
        catch_value_error=True,
    )
    typer.echo(f"finalization requested for flow {flow_id}")


@flow_app.command("resume")
def flow_resume(flow_id: int) -> None:
    """在已归档的 Flow 上重新开工。"""
    _run_flow_action(
        flow_id,
        lambda _s, service, flow: service.resume(flow, expected_attempt_id=flow.required_attempt_id),
        catch_value_error=True,
    )
    typer.echo(f"flow {flow_id}: queued")


@flow_app.command("verify")
def flow_verify(flow_id: Annotated[int | None, typer.Argument()] = None) -> None:
    """重放 Flow 事实账本并与 flows 当前行比较；只报告差异，不修改数据。"""
    with _store() as store:
        ids = [flow_id] if flow_id is not None else store.flows.iter_flow_ids()
        failed = False
        matched = 0
        for identity in ids:
            try:
                differences = store.flows.verify(identity)
            except ValueError as error:
                message = "执行记录归属不一致" if "attempt" in str(error).lower() else str(error)
                typer.echo(f"flow {identity}: {message}", err=True)
                failed = True
                continue
            if differences is None:
                typer.echo(f"flow {identity}: 历史只读，跳过重放")
                continue
            for column, (replayed, stored) in differences.items():
                if column == "current_attempt_id":
                    typer.echo(f"flow {identity}: 当前执行与账本不一致", err=True)
                    continue
                typer.echo(f"flow {identity} {column}: ledger={replayed!r} stored={stored!r}",
                           err=True)
            failed = failed or bool(differences)
            matched += not differences
    if failed:
        raise typer.Exit(1)
    typer.echo(f"{matched} flow(s) match their ledger")


@flow_app.command("history")
def flow_history(flow_id: int) -> None:
    """按记录顺序显示 Flow 历史，包括归档和重新开工前后的记录。"""
    from app.persistence.activity import ActivityStore

    with _store() as store:
        if store.flows.get_flow(flow_id) is None:
            raise typer.Exit(1)
        for item in ActivityStore(store.database).history(flow_id):
            row = item.model_dump(mode="json", include={"version", "occurred_at", "title"})
            row.update({key: item.metadata[key] for key in (
                "state", "archive_reason", "archive_summary", "job_id", "pr_number"
            ) if item.metadata.get(key) is not None})
            typer.echo(json.dumps(row, ensure_ascii=False))


def _read_replay(flow_id: int, through_version: int | None) -> FlowReplay:
    from psycopg import Error

    from app.domain.flow_policy import ReplayFailure
    from app.persistence.diagnostics import open_diagnostic_database, read_flow_replay

    try:
        with open_diagnostic_database() as db:
            replay = read_flow_replay(db, flow_id, through_version)
    except ReplayFailure as error:
        typer.echo(f"flow {flow_id} v{error.version}: {error}", err=True)
        raise typer.Exit(1) from None
    except (ValidationError, Error):
        typer.echo(f"flow {flow_id}: invalid configuration or database read failure", err=True)
        raise typer.Exit(1) from None
    except ValueError as error:
        typer.echo(f"flow {flow_id}: {error}", err=True)
        raise typer.Exit(1) from None
    if replay is None:
        typer.echo(f"flow {flow_id}: history_only, 历史只读，跳过重放")
        raise typer.Exit()
    origin = replay.steps[0]
    if origin.fact.kind == "snapshot":
        typer.echo(f"flow {flow_id}: history available from snapshot v{origin.version}", err=True)
    return replay


@flow_app.command("trace")
def flow_trace(
    flow_id: int,
    after_version: Annotated[int, typer.Option(min=0)] = 0,
    through_version: Annotated[int | None, typer.Option(min=0)] = None,
) -> None:
    """按版本显示 (after-version, through-version] 内的事实及转换前后状态。"""
    replay = _read_replay(flow_id, through_version)
    if after_version > replay.through_version:
        raise typer.BadParameter("after-version exceeds through-version")
    for version, observed_at, fact, before, after in replay.steps:
        if version <= after_version:
            continue
        typer.echo(json.dumps({
            "flow_id": flow_id, "version": version, "event": fact.kind, "attempt_id": fact.attempt_id,
            "occurred_at": fact.occurred_at.isoformat(), "observed_at": observed_at.isoformat(),
            "job_id": fact.trigger if isinstance(fact.trigger, int) else None,
            "source": "job" if isinstance(fact.trigger, int) else fact.trigger or "unknown",
            "before": before.state if before else None, "after": after.state,
            "before_archive_reason": before.archive_reason if before else None,
            "after_archive_reason": after.archive_reason,
        }))


@flow_app.command("replay")
def flow_replay(
    flow_id: int,
    through_version: Annotated[int | None, typer.Option(min=0)] = None,
) -> None:
    """只读重放至指定活动版本，默认在活动头核对当前行。"""
    replay = _read_replay(flow_id, through_version)
    last = replay.steps[-1]
    typer.echo(json.dumps({
        "flow_id": flow_id, "through_version": replay.through_version, "version": last.version,
        "state": last.after.state, "current_attempt_id": last.after.current_attempt_id,
        "archive_reason": last.after.archive_reason, "differences": replay.differences,
    }))
    if replay.differences:
        raise typer.Exit(1)


if __name__ == "__main__":
    app()
