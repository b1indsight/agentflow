"""Execute protocol tasks against worker-local agents and workspaces."""

from __future__ import annotations

import asyncio
import json
import tempfile
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal

from loguru import logger
from pydantic import ValidationError

from app.contracts.conversation import ConversationFailure
from app.contracts.protocol.execution import (
    AgentUsage,
    AskResult,
    AskTask,
    AssignmentArguments,
    CodingResult,
    CodingTask,
    ExecutionResult,
    ExecutionTask,
    PreparationInput,
    PreparationOutput,
    WorkspaceInitResult,
    WorkspaceInitTask,
)
from app.domain.ask import AskResponseError, StandaloneAskInput
from app.domain.models import CodingOutput, PushCapability, VcsKind, WorkspaceBinding, utcnow
from app.domain.steps import TaskSteps
from app.worker.agent_models import (
    CodingExecutionContext,
    CodingExecutionResult,
    SessionBusy,
    SessionUnavailable,
)
from app.worker.agents.base import CodingAgent
from app.worker.agents.history_file import AmpAttachmentURL
from app.worker.agents.history_links import link_result
from app.worker.execution.ask import AskExecutionError, AskRunner
from app.worker.execution.mcp import FlowToolCaller, WorkerMCP
from app.worker.execution.merge_check import JobMergeCheck
from app.worker.execution.preparation import apply_preparation, preparation_request
from app.worker.execution.prompts import (
    PUSH_RENEWED,
    build_coding_prompt,
    build_initial_correction_prompt,
    build_pr_correction_prompt,
)
from app.worker.state.execution import ExecutionState
from app.worker.state.record import AgentInvocationRecord
from app.worker.state.sessions import attempt_session, bind_session
from app.worker.workspace.checkout import require_idle_repository
from app.worker.workspace.credentials import push_redactions, require_gh
from app.worker.workspace.skill import SkillService
from app.worker.workspace.vcs import (
    VcsExecutionContext,
    VcsVerificationError,
    head_snapshot,
    local_commit,
    prepare_pr_context,
    prepare_vcs_context,
    verify_revision_outcome,
    verify_vcs_outcome,
)
from app.worker.workspace.workspaces import (
    RepositoryWorkspaces,
    WorkspaceCheckout,
    WorkspaceOwnershipError,
)

VCS_VERIFICATION_EXIT_CODE = 65
CORRECTION_LIMIT = 1


@dataclass
class ExecutionContext:
    """Per-assignment observations survive reconnects but never move to the next job."""

    state: ExecutionState
    agent_usage: AgentUsage | None = None


class WorkerExecutor:
    """Run one assignment using only worker-local resources.

    The executor deliberately has no Store or GitHub client. Persistent state transitions and
    GitHub side effects remain owned by the control plane.
    """

    def __init__(
        self,
        code_agent: CodingAgent | None = None,
        *,
        workspaces: RepositoryWorkspaces | None = None,
        skills: SkillService | None = None,
        asks: AskRunner | None = None,
        allowed_agents: Mapping[str, CodingAgent] | None = None,
        register_activity: Callable[[WorkspaceBinding, Path | AmpAttachmentURL], Awaitable[str]] | None = None,
        renew: Callable[[AssignmentArguments], Awaitable[PushCapability]] | None = None,
    ) -> None:
        self.code_agent = code_agent
        self.asks = asks or AskRunner()
        self.allowed_agents = allowed_agents or {}
        self.register_activity = register_activity
        self.renew = renew
        self.workspaces = workspaces
        self._skills = skills or (SkillService.for_pool(workspaces) if workspaces else None)

    @property
    def skills(self) -> SkillService:
        assert self._skills is not None
        return self._skills

    def _resolve_agent(self, task: AskTask | CodingTask) -> CodingAgent:
        assert self.code_agent is not None
        if task.coding_agent is None or task.coding_agent == self.code_agent.backend:
            return self.code_agent
        agent = self.allowed_agents.get(task.coding_agent)
        if agent is None:
            raise ValueError(f"coding agent {task.coding_agent} is not authorized on this worker")
        return agent

    @contextmanager
    def _redaction_scope(self, state: ExecutionState) -> Iterator[None]:
        scope = push_redactions.set(state.push_tokens)
        try:
            yield
        finally:
            push_redactions.reset(scope)

    async def execute(
        self, task: ExecutionTask, secret: PushCapability | None = None,
        *, context: ExecutionContext, tool_caller: FlowToolCaller
    ) -> ExecutionResult:
        """Use the execution owner's tool caller, independent of the current connection."""
        state = context.state
        assignment = state.assignment
        if assignment is None or assignment.task != task:
            if isinstance(task, CodingTask):
                return _vcs_failure("", "binding", "coding assignment target is missing")
            detail = "ask assignment target is missing" if isinstance(task, AskTask) else "workspace initialization target changed"
            raise VcsVerificationError("binding", detail)
        if isinstance(task, WorkspaceInitTask):
            with self._redaction_scope(state):
                workspace = await self._open_workspace(state, assignment, secret)
                return WorkspaceInitResult(base_sha=workspace.baseline)
        if isinstance(task, AskTask) and isinstance(task.input, StandaloneAskInput):
            return AskResult(output=await self.asks.ask(
                task.input, coding_agent=task.coding_agent, model=assignment.model, effort=assignment.effort,
            ))
        agent = self._resolve_agent(task)
        if isinstance(task, AskTask):
            with self._redaction_scope(state):
                workspace = await self._open_workspace(state, assignment)
                return await self._ask(state, task, agent, assignment, workspace)
        return await self._code(context, task, secret, tool_caller, agent, assignment)

    async def _attach_coding_metadata(
        self,
        context: ExecutionContext,
        agent: CodingAgent,
        workspace: WorkspaceCheckout,
        result: CodingResult,
        task: CodingTask,
    ) -> None:
        try:
            result.workspace_diff, _ = await workspace.diff(delivered=result.remote_sha)
        except (OSError, VcsVerificationError) as error:
            # Display metadata must not turn a completed coding task into a failure.
            logger.debug("workspace diff unavailable after execution: {}", type(error).__name__)
        if session_id := attempt_session(context.state.worker_root, task.attempt_id):
            try:
                async with asyncio.timeout(8):
                    context.agent_usage = await agent.read_usage(session_id)
            except (ConversationFailure, OSError, ValueError, RecursionError) as error:
                logger.debug("usage unavailable after coding: {}", type(error).__name__)

    async def _open_workspace(
        self, state: ExecutionState, assignment: AssignmentArguments, secret: PushCapability | None = None,
    ) -> WorkspaceCheckout:
        binding = state.workspace_target(assignment)
        task = assignment.task
        if isinstance(task, WorkspaceInitTask):
            capability = await self._credentials(state, secret, task.repo, assignment)
            assert self.workspaces is not None
            workspace = await self.workspaces.prepare(
                binding, current_target=lambda: state.workspace_target(assignment),
                base_branch=task.base_branch, base_sha=task.base_sha, push_token=capability, skills=self.skills,
            )
        else:
            try:
                assert self.workspaces is not None
                workspace = self.workspaces.get(binding)
            except WorkspaceOwnershipError as error:
                # Keep the public failure detail used in retry prompts.
                kind = "ask" if isinstance(task, AskTask) else "coding"
                raise VcsVerificationError("binding", f"{kind} workspace changed") from error
        state.bind_workspace(workspace.binding)
        return workspace

    async def _ask(
        self, state: ExecutionState, task: AskTask, agent: CodingAgent, assignment: AssignmentArguments, workspace: WorkspaceCheckout,
    ) -> AskResult:
        """Run read-only workspace preparation with utility model settings."""
        await workspace.clean()
        skills = self.skills.for_workspace(workspace)
        candidates = skills.optional_candidates()
        try:
            assert isinstance(task.input, PreparationInput)
            request = preparation_request(task.input, candidates)
            if request is None:
                return AskResult(output=PreparationOutput())
        except ValidationError as exc:
            raise VcsVerificationError("ask", "invalid ask preparation input") from exc
        head_before, jj_before = await head_snapshot(workspace.path)

        def record(run: CodingExecutionResult) -> None:
            state.record_invocation(AgentInvocationRecord(
                mode="start", session_id=run.session_id, exit_code=run.exit_code, failure=run.failure_kind,
            ))

        try:
            response = await self.asks.ask(
                request, agent=agent, cwd=workspace.path, model=assignment.model, effort=assignment.effort,
                skill_dirs=self.skills.directories(workspace), record=record,
            )
        except AskExecutionError as exc:
            raise VcsVerificationError("ask", exc.run.failure_detail or "ask preparation failed") from exc
        except ValidationError as exc:
            raise VcsVerificationError("ask", "invalid ask response JSON") from exc
        await require_idle_repository(workspace.path)
        head_after, jj_after = await head_snapshot(
            workspace.path, check_git=head_before is not None, check_jj=jj_before is not None,
        )
        if head_before is not None and head_after != head_before:
            raise VcsVerificationError("ask", "ask preparation moved repository HEAD")
        if jj_before is not None and jj_after != jj_before:
            raise VcsVerificationError("ask", "ask preparation moved jj working copy")

        try:
            output = response.parse_for(request)
        except (AskResponseError, ValidationError) as exc:
            raise VcsVerificationError("ask", "invalid ask response JSON") from exc
        return AskResult(output=apply_preparation(task.input, candidates, skills, output))

    async def _credentials(
        self, state: ExecutionState, secret: PushCapability | None, repository: str, assignment: AssignmentArguments,
    ) -> PushCapability:
        if secret is None or secret.repository != repository:
            raise VcsVerificationError("capability", "push credential is missing or belongs to another repository")
        push = secret
        if push.expires_at.tzinfo is None:
            raise VcsVerificationError("capability", "push credential has no expiry timezone")
        state.push_tokens.add(push.token)
        if push.expires_at <= utcnow():
            if self.renew is None or state.assignment is not assignment:
                raise VcsVerificationError("capability", "push credential renewal unavailable")
            push = await self.renew(assignment)
            if (state.assignment is not assignment or push.repository != repository
                    or push.bot_login != secret.bot_login or push.bot_user_id != secret.bot_user_id
                    or push.expires_at.tzinfo is None or push.expires_at <= utcnow()):
                raise VcsVerificationError("capability", "invalid renewed push credential")
            state.push_tokens.add(push.token)
        # Git credentials are line-delimited; never let a malformed grant inject another field.
        if not all("!" <= c <= "~" for c in push.token.get_secret_value()):
            raise VcsVerificationError("capability", "invalid push credential")
        require_gh(push, repository)
        return push

    async def _code(
        self,
        execution: ExecutionContext,
        task: CodingTask,
        secret: PushCapability | None,
        tool_caller: FlowToolCaller,
        agent: CodingAgent,
        assignment: AssignmentArguments,
    ) -> CodingResult:
        state = execution.state
        session_id = attempt_session(state.worker_root, task.attempt_id)
        workspace: WorkspaceCheckout | None = None
        result: CodingResult
        with self._redaction_scope(state):
            try:
                if (task.pr_number is not None or task.continue_attempt) and not session_id:
                    raise VcsVerificationError("binding", "original Attempt is unavailable")
                capability = await self._credentials(state, secret, task.repo, assignment)
                workspace = await self._open_workspace(state, assignment)
                answer_sha = await local_commit(workspace.path) if task.purpose == "answer" else None
                if (task.pr_number or task.previous_head_sha) and answer_sha is None:
                    vcs_context = await prepare_pr_context(workspace.path, task.branch, capability, remote=task.remote)
                else:
                    vcs_context = await prepare_vcs_context(
                        workspace.path, task.branch, remote=task.remote, ignore_working_copy=answer_sha is not None,
                    )
                    vcs_context = replace(vcs_context, push_token=capability)
                    if session_id and task.pr_number is None:
                        baseline = workspace.baseline
                        vcs_context = replace(vcs_context, git_base_sha=baseline, jj_ancestor_sha=baseline,
                                              jj_base_sha=baseline if vcs_context.jj_base_sha else None)
                if answer_sha is None:
                    await workspace.configure_git_identity(capability.bot_login, capability.bot_user_id)
                skill_dirs = self.skills.directories(workspace)
            except VcsVerificationError as error:
                result = _vcs_failure("", error.stage, str(error))
            except OSError:
                result = _vcs_failure(
                    "", "bootstrap", "repository filesystem preparation failed",
                )
            else:
                result = await self._run_coding_turns(
                    execution, task, capability, tool_caller, agent, assignment, workspace,
                    vcs_context, skill_dirs, answer_sha, session_id,
                )
                if result.output and (register := self.register_activity):
                    try:
                        display = await link_result(result.output, lambda source: register(assignment.binding, source))
                        if display:
                            result.last_message = display
                    except (ExceptionGroup, OSError, RuntimeError, ValueError) as error:
                        # Preview availability must not change the outcome of an executed turn.
                        logger.debug("activity files unavailable: {}", type(error).__name__)
        if workspace is not None:
            await self._attach_coding_metadata(execution, agent, workspace, result, task)
        return result

    async def _run_coding_turns(
        self,
        execution: ExecutionContext,
        task: CodingTask,
        capability: PushCapability,
        tool_caller: FlowToolCaller,
        agent: CodingAgent,
        assignment: AssignmentArguments,
        workspace: WorkspaceCheckout,
        vcs_context: VcsExecutionContext,
        skill_dirs: tuple[Path, ...],
        answer_sha: str | None,
        session_id: str | None,
    ) -> CodingResult:
        state = execution.state
        turn_prompt = build_coding_prompt(task, resuming=bool(session_id))
        run: CodingExecutionResult | None = None
        with _output_schema_path(CodingOutput) as schema_path:
            try:
                merge_check = JobMergeCheck(task.base_branch)
                async with WorkerMCP(
                    tool_caller, vcs_context, merge_check=merge_check if task.pr_number is None else None,
                    allow_open_pr=task.pr_number is None, allow_commands=task.purpose == "code",
                ) as mcp:
                    context = CodingExecutionContext(
                        github=capability, mcp_url=mcp.url, mcp_token=mcp.token, images=tuple(task.images),
                        skill_dirs=skill_dirs,
                        history_owner=(assignment.binding, task.attempt_id),
                        task_steps=(
                            TaskSteps(lambda: state.assignment is assignment and mcp.last_result is None)
                            if agent.backend == "codex" and task.purpose == "code" else None
                        ),
                        on_session_started=lambda sid: bind_session(state.worker_root, task.attempt_id, sid),
                    )
                    corrections = 0
                    while True:
                        mode: Literal["start", "resume"] = "resume" if session_id else "start"
                        if session_id:
                            try:
                                run = await agent.resume(
                                    session_id, turn_prompt, cwd=workspace.path,
                                    output_schema=schema_path, context=context,
                                )
                            except SessionUnavailable:
                                return self._session_unavailable(state, session_id)
                        else:
                            run = await agent.start(
                                turn_prompt, workspace.path, output_schema=schema_path, context=context,
                                model=assignment.model, effort=assignment.effort,
                            )
                        if session_id is None:
                            session_id = attempt_session(state.worker_root, task.attempt_id)
                            if session_id is None and run.session_id:
                                bind_session(state.worker_root, task.attempt_id, run.session_id)
                                session_id = run.session_id
                        if context.images:
                            context = replace(context, images=())
                        state.record_invocation(AgentInvocationRecord(
                            mode=mode, session_id=run.session_id, exit_code=run.exit_code, failure=run.failure_kind,
                        ))
                        if run.session_id != session_id:
                            return _vcs_failure(
                                run.last_message, "binding", "agent changed Attempt identity",
                            )
                        try:
                            output = CodingOutput.model_validate_json(run.last_message) if not run.exit_code else None
                        except ValidationError:
                            output = None
                        expired = (
                            bool(session_id) and answer_sha is None and not (output and output.finish)
                            and capability.expires_at <= utcnow()
                        )
                        if expired:
                            capability = await self._credentials(state, capability, task.repo, assignment)
                            context = replace(context, github=capability)
                            mcp.vcs_context = vcs_context = replace(vcs_context, push_token=capability)
                        result = await self._turn_result(state, task, run, vcs_context, mcp, answer_sha, output)
                        conflict = None
                        if (
                            task.pr_number and task.purpose == "code" and result.exit_code == 0
                            and result.commit_sha and state.assignment is assignment
                        ):
                            # prepare_pr_context verifies that Git and colocated jj share this remote.
                            conflict = await merge_check.prompt(vcs_context, result.commit_sha, VcsKind.GIT)
                        # Verification awaits subprocesses; check authority before accepting or resuming.
                        if state.assignment is not assignment:
                            raise VcsVerificationError("binding", "assignment changed during completion checks")
                        if not session_id:
                            return result
                        if conflict:
                            turn_prompt = conflict
                        elif result.exit_code == 0 or corrections == CORRECTION_LIMIT:
                            if result.exit_code != 0 and corrections:
                                result.last_message += (
                                    f"\n\nCorrection attempts: {corrections}/{CORRECTION_LIMIT}"
                                )
                            return result
                        elif expired and mcp.last_result is None:
                            turn_prompt = PUSH_RENEWED
                        elif task.pr_number is not None:
                            turn_prompt = build_pr_correction_prompt(result)
                        else:
                            turn_prompt = build_initial_correction_prompt(
                                vcs_context, result.failure_stage or "execution",
                                result.failure_detail or "completion checks failed", mcp.last_result,
                            )
                        if not conflict:
                            corrections += 1
                            logger.info(
                                "feeding turn failure back to CodingAgent: stage={} correction={}",
                                result.failure_stage, corrections,
                            )
            except SessionBusy:
                return CodingResult(
                    last_message="Attempt busy. Retry when history recovery completes.",
                    exit_code=1, failure_stage="execution", failure_detail="Attempt busy",
                )
            except VcsVerificationError as error:
                return _vcs_failure(
                    run.last_message if run else "", error.stage, str(error),
                )

    def _session_unavailable(self, state: ExecutionState, session_id: str) -> CodingResult:
        state.record_invocation(AgentInvocationRecord(
            mode="resume", session_id=session_id, exit_code=VCS_VERIFICATION_EXIT_CODE, failure="session_unavailable",
        ))
        return _vcs_failure("", "binding", "original Attempt is unavailable")

    async def _turn_result(
        self, state: ExecutionState, task: CodingTask, run: CodingExecutionResult, vcs_context: VcsExecutionContext,
        mcp: WorkerMCP, answer_sha: str | None, output: CodingOutput | None,
    ) -> CodingResult:
        """Verify only the action authorized for this turn before accepting its receipt."""
        result = CodingResult(last_message=run.last_message, exit_code=run.exit_code)
        if run.exit_code:
            result.failure_stage = "execution"
            result.failure_detail = run.failure_detail or "CodingAgent exited unsuccessfully; execution may have occurred"
            return result
        try:
            if not run.session_id:
                raise VcsVerificationError("binding", "missing Attempt binding")
            if output is None:
                return _vcs_failure(run.last_message, "result", "invalid coding output")
            if output.finish and mcp.last_result:
                raise VcsVerificationError("delivery", "finish conflicts with open_pr")
            if task.pr_number is None and output.finish is None and mcp.last_result is None:
                raise VcsVerificationError("delivery", "finish or open_pr required")
            if answer_sha is not None:
                if await local_commit(vcs_context.repo_path) != answer_sha:
                    raise VcsVerificationError("commit", "answer changed the local commit")
                result.commit_sha = answer_sha
            elif output.finish is None:
                backend = state.coding_vcs(task.attempt_id)
                if backend is None:
                    if mcp.last_vcs_outcome is not None:
                        backend = mcp.last_vcs_outcome.backend
                    else:
                        backend = VcsKind.JJ if vcs_context.jj_base_sha else VcsKind.GIT
                if task.pr_number or task.previous_head_sha:
                    outcome = await verify_revision_outcome(vcs_context, backend)
                    result.baseline_sha = vcs_context.git_base_sha
                else:
                    outcome = await verify_vcs_outcome(vcs_context, backend)
                if mcp.last_result and outcome.commit_sha != mcp.last_result.head_sha:
                    raise VcsVerificationError("delivery", "delivery head changed after flow.open_pr")
                state.bind_coding_vcs(task.attempt_id, backend)
                result.branch, result.commit_sha, result.remote_sha = outcome.branch, outcome.commit_sha, outcome.remote_sha
            result.output = output
            result.delivery_receipt = mcp.last_result
            result.input_request = output.finish.message if output.finish else None
        except VcsVerificationError as error:
            return _vcs_failure(run.last_message, error.stage, str(error))
        return result


@contextmanager
def _output_schema_path(model: type[CodingOutput]) -> Iterator[Path]:
    """Write the caller's schema to a private temporary directory for its CodingAgent."""
    with tempfile.TemporaryDirectory(prefix="coding-schema-") as directory:
        path = Path(directory) / "schema.json"
        schema = model.model_json_schema()
        schema["required"] = list(schema["properties"])
        for definition in schema.get("$defs", {}).values():
            if "properties" in definition:
                definition["required"] = list(definition["properties"])
        path.write_text(json.dumps(schema))
        yield path


def _vcs_failure(
    last_message: str, stage: str, detail: str
) -> CodingResult:
    message = f"VCS verification failed [{stage}]: {detail}"
    if last_message:
        message = f"{last_message.rstrip()}\n\n{message}"
    return CodingResult(
        last_message=message,
        exit_code=VCS_VERIFICATION_EXIT_CODE,
        failure_stage=stage,
        failure_detail=detail,
    )
