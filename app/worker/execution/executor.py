"""Execute protocol tasks against worker-local agents and workspaces."""

from __future__ import annotations

import asyncio
import json
import subprocess
import tempfile
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from pathlib import Path

from loguru import logger
from pydantic import ValidationError

from app.contracts.conversation import ConversationFailure
from app.contracts.protocol.ask import WorkspaceAskOutput
from app.contracts.protocol.execution import (
    AskResult,
    AskTask,
    AssignmentArguments,
    CodingResult,
    CodingTask,
    ExecutionResult,
    ExecutionTask,
    WorkspaceInitResult,
    WorkspaceInitTask,
)
from app.contracts.turn_content import coding_failure_status
from app.domain.ask import AskResponseError
from app.domain.models import (
    CodingExecutionContext,
    CodingExecutionResult,
    CodingOutput,
    PushCapability,
    SessionBusy,
    SessionUnavailable,
    VcsKind,
    utcnow,
)
from app.worker.agents.base import CodingAgent
from app.worker.execution.mcp import FlowToolCaller, WorkerMCP
from app.worker.execution.merge_check import JobMergeCheck
from app.worker.execution.preparation import apply_preparation, preparation_request
from app.worker.state.execution import ExecutionState
from app.worker.state.record import AgentInvocationRecord
from app.worker.workspace.credentials import push_redactions, require_gh
from app.worker.workspace.prompts import (
    add_backend_instructions,
    build_initial_correction_prompt,
    build_initial_prompt,
    build_resume_prompt,
)
from app.worker.workspace.skill import SkillService
from app.worker.workspace.vcs import (
    VcsExecutionContext,
    VcsVerificationError,
    _required_stdout,
    agent_guidance,
    local_commit,
    prepare_pr_context,
    prepare_vcs_context,
    require_idle_repository,
    verify_revision_outcome,
    verify_vcs_outcome,
)
from app.worker.workspace.workspace import Workspace, WorkspaceOwnershipError
from app.worker.workspace.workspaces import RepositoryWorkspaces

VCS_VERIFICATION_EXIT_CODE = 65
CORRECTION_LIMIT = 1
WORKFLOW_PUSH_GUIDANCE = (
    "If GitHub denies .github/workflows/ changes, keep the commit, report the path and check "
    "App installation approval for Workflows write and credential freshness. Never print credentials."
)
PUSH_RENEWED = "Your push credential was renewed. Continue the original task. " + WORKFLOW_PUSH_GUIDANCE


async def _head_snapshot(
    workspace: Path, *, check_git: bool = True, check_jj: bool = True,
) -> tuple[str | None, str | None]:
    git_head = (
        await _required_stdout("ask", "git", "rev-parse", "--verify", "HEAD", cwd=workspace)
        if check_git and (workspace / ".git").exists() else None
    )
    jj_head = (
        await _required_stdout("ask", "jj", "log", "-r", "@", "--no-graph", "-T", "commit_id", cwd=workspace)
        if check_jj and (workspace / ".jj").exists() else None
    )
    return git_head, jj_head


class WorkerExecutor:
    """Run one assignment using only worker-local resources.

    The executor deliberately has no Store or GitHub client. Persistent state transitions and
    GitHub side effects remain owned by the control plane.
    """

    def __init__(
        self,
        worker_root: Path,
        code_agent: CodingAgent,
        *,
        worker_id: str,
        state: ExecutionState,
        workspaces: RepositoryWorkspaces,
        skills: SkillService | None = None,
        allowed_agents: Mapping[str, CodingAgent] | None = None,
        on_session_started: Callable[[str], None] | None = None,
        renew: Callable[[AssignmentArguments], Awaitable[PushCapability]] | None = None,
    ) -> None:
        self.worker_root = worker_root
        self.code_agent = code_agent
        self.allowed_agents = allowed_agents or {}
        self.worker_id = worker_id
        self.state = state
        self.renew = renew
        self.on_session_started = on_session_started
        if workspaces.root != worker_root.absolute() or workspaces.worker_id != worker_id:
            raise ValueError("shared workspace pool belongs to another worker/root")
        self.workspaces = workspaces
        self.skills = skills or SkillService.for_pool(workspaces)

    async def execute(
        self, task: ExecutionTask, secret: PushCapability | None = None,
        *, tool_caller: FlowToolCaller
    ) -> ExecutionResult:
        """Use the execution owner's tool caller, independent of the current connection."""
        assignment = self.state.assignment
        if assignment is None or assignment.task != task:
            if isinstance(task, CodingTask):
                return _vcs_failure(task.resume_session_id, "", "binding", "coding assignment target is missing")
            detail = "ask assignment target is missing" if isinstance(task, AskTask) else "workspace initialization target changed"
            raise VcsVerificationError("binding", detail)
        scope = push_redactions.set(self.state.push_tokens)
        try:
            if isinstance(task, WorkspaceInitTask):
                workspace = await self._open_workspace(assignment, secret)
                return WorkspaceInitResult(base_sha=workspace.baseline)

            if task.coding_agent is None or task.coding_agent == self.code_agent.backend:
                agent: CodingAgent | None = self.code_agent
            else:
                agent = self.allowed_agents.get(task.coding_agent)
            if agent is None:
                raise ValueError(f"coding agent {task.coding_agent} is not authorized on this worker")
            if isinstance(task, AskTask):
                workspace = await self._open_workspace(assignment)
                return await self._ask(task, agent, assignment, workspace)
            try:
                if task.pr_number is not None and not task.resume_session_id:
                    raise VcsVerificationError("session", "existing PR requires the original session")
                capability = await self._credentials(secret, task.repo, assignment)
                workspace = await self._open_workspace(assignment)
            except VcsVerificationError as error:
                return _vcs_failure(task.resume_session_id, "", error.stage, str(error))
            except OSError:
                return _vcs_failure(task.resume_session_id, "", "bootstrap", "repository filesystem preparation failed")
            result = await self._code(task, capability, tool_caller, agent, assignment, workspace)
        finally:
            push_redactions.reset(scope)
        try:
            result.workspace_diff, _ = await workspace.diff(delivered=result.remote_sha)
        except (OSError, VcsVerificationError, subprocess.CalledProcessError) as error:
            # Display metadata must not turn a completed coding task into a failure.
            logger.debug("workspace diff unavailable after execution: {}", type(error).__name__)
        if result.session_id:
            try:
                async with asyncio.timeout(8):
                    self.state.agent_usage = await agent.read_usage(result.session_id)
            except (ConversationFailure, OSError, ValueError, RecursionError) as error:
                logger.debug("usage unavailable after coding: {}", type(error).__name__)
        return result

    async def _open_workspace(
        self, assignment: AssignmentArguments, secret: PushCapability | None = None,
    ) -> Workspace:
        binding = self.state.workspace_target(assignment)
        task = assignment.task
        if isinstance(task, WorkspaceInitTask):
            capability = await self._credentials(secret, task.repo, assignment)
            workspace = await self.workspaces.get(
                binding, initial_target=lambda: self.state.workspace_target(assignment),
                base_branch=task.base_branch, base_sha=task.base_sha, push_token=capability, skills=self.skills,
            )
        else:
            try:
                workspace = await self.workspaces.get(binding)
            except WorkspaceOwnershipError as error:
                # Keep the public failure detail used in retry prompts.
                kind = "ask" if isinstance(task, AskTask) else "coding"
                raise VcsVerificationError("binding", f"{kind} workspace changed") from error
        self.state.bind_workspace(workspace.binding)
        return workspace

    async def _ask(
        self, task: AskTask, agent: CodingAgent, assignment: AssignmentArguments, workspace: Workspace,
    ) -> AskResult:
        """Run read-only workspace preparation with utility model settings."""
        skills = self.skills.for_workspace(workspace)
        candidates = skills.optional_candidates()
        if not task.need_naming and not candidates:
            return AskResult()

        try:
            request = preparation_request(task, candidates)
        except ValidationError as exc:
            raise VcsVerificationError("ask", "invalid ask preparation input") from exc
        head_before, jj_before = await _head_snapshot(workspace.path)
        context = CodingExecutionContext(
            images=tuple(request.images),
            skill_dirs=skills.directories(),
            keep_session=False,
        )
        # Keep the preparation prompt verbatim. Message-list CLI prompts prohibit repository reads.
        with tempfile.TemporaryDirectory(prefix="agentflow-ask-schema-") as schema_dir:
            schema_path = Path(schema_dir) / "output-schema.json"
            schema_path.write_text(json.dumps(request.output_schema, ensure_ascii=False, allow_nan=False), encoding="utf-8")
            message, = request.messages
            run = await agent.start(
                message.content, workspace.path, output_schema=schema_path, context=context,
                model=assignment.model, effort=assignment.effort, max_output_bytes=request.max_output_bytes,
            )
        self.state.record_invocation(AgentInvocationRecord(
            mode="start", session_id=run.session_id, exit_code=run.exit_code, failure=run.failure_kind,
        ))
        if run.exit_code or run.failure_kind:
            raise VcsVerificationError("ask", run.failure_detail or "ask preparation failed")
        await require_idle_repository(workspace.path)
        head_after, jj_after = await _head_snapshot(
            workspace.path, check_git=head_before is not None, check_jj=jj_before is not None,
        )
        if head_before is not None and head_after != head_before:
            raise VcsVerificationError("ask", "ask preparation moved repository HEAD")
        if jj_before is not None and jj_after != jj_before:
            raise VcsVerificationError("ask", "ask preparation moved jj working copy")

        try:
            response = WorkspaceAskOutput(
                request_id=request.request_id, request_digest=request.digest,
                text=run.last_message, session_id=run.session_id,
                adapter_version=agent.adapter_version, model=run.model,
            )
            output = response.parse_for(request)
        except (AskResponseError, ValidationError) as exc:
            raise VcsVerificationError("ask", "invalid ask response JSON") from exc
        return apply_preparation(task, candidates, skills, output, response.session_id)

    async def _credentials(
        self, secret: PushCapability | None, repository: str, assignment: AssignmentArguments,
    ) -> PushCapability:
        if secret is None or secret.repository != repository:
            raise VcsVerificationError("capability", "push credential is missing or belongs to another repository")
        push = secret
        if push.expires_at.tzinfo is None:
            raise VcsVerificationError("capability", "push credential has no expiry timezone")
        self.state.push_tokens.add(push.token)
        if push.expires_at <= utcnow():
            if self.renew is None or self.state.assignment is not assignment:
                raise VcsVerificationError("capability", "push credential renewal unavailable")
            push = await self.renew(assignment)
            if (self.state.assignment is not assignment or push.repository != repository
                    or push.bot_login != secret.bot_login or push.bot_user_id != secret.bot_user_id
                    or push.expires_at.tzinfo is None or push.expires_at <= utcnow()):
                raise VcsVerificationError("capability", "invalid renewed push credential")
            self.state.push_tokens.add(push.token)
        # Git credentials are line-delimited; never let a malformed grant inject another field.
        if not all("!" <= c <= "~" for c in push.token.get_secret_value()):
            raise VcsVerificationError("capability", "invalid push credential")
        require_gh(push, repository)
        return push

    async def _code(
        self, task: CodingTask, capability: PushCapability, tool_caller: FlowToolCaller,
        agent: CodingAgent, assignment: AssignmentArguments, workspace: Workspace,
    ) -> CodingResult:
        try:
            answer_sha = await local_commit(workspace.path) if task.purpose == "answer" else None
            if (task.pr_number or task.previous_head_sha) and answer_sha is None:
                vcs_context = await prepare_pr_context(workspace.path, task.branch, capability, remote=task.remote)
            else:
                vcs_context = await prepare_vcs_context(
                    workspace.path, task.branch, remote=task.remote, ignore_working_copy=answer_sha is not None,
                )
                vcs_context = replace(vcs_context, push_token=capability)
                if task.resume_session_id and task.pr_number is None:
                    baseline = workspace.baseline
                    vcs_context = replace(vcs_context, git_base_sha=baseline, jj_ancestor_sha=baseline,
                                          jj_base_sha=baseline if vcs_context.jj_base_sha else None)
            if answer_sha is None:
                await workspace.configure_git_identity(capability.bot_login, capability.bot_user_id)
            skill_dirs = self.skills.for_workspace(workspace).directories()
        except VcsVerificationError as error:
            return _vcs_failure(task.resume_session_id, "", error.stage, str(error))
        except OSError:
            return _vcs_failure(task.resume_session_id, "", "bootstrap", "repository filesystem preparation failed")
        if task.pr_number is not None:
            rules = ("Answer only. Do not modify code, commit or push." if task.purpose == "answer" else
                     "Continue in the existing checkout. Preserve local and remote changes. "
                     "Ordinary push to the existing PR branch if needed; no change is acceptable.")
            prompt = add_backend_instructions(
                task.task_content, f"\n\n{rules} Target PR #{task.pr_number}, branch {task.branch}. "
                "Set finish.wait_for only to direct child Flow IDs whose results you must await, otherwise null. "
                "To pause return finish with message and notify (null inherits, [] suppresses) and input_request=null. "
                "Otherwise return finish=null. Return the requested JSON schema.",
            )
        elif task.resume_session_id:
            prompt = build_resume_prompt(task.task_content, task.branch)
        else:
            prompt = build_initial_prompt(task.task_content, agent_guidance(task.branch, remote=task.remote))
        if task.purpose == "code":
            prompt = add_backend_instructions(
                prompt, "\n\n" + WORKFLOW_PUSH_GUIDANCE +
                "\nUse flow.get_flow_info(flow_id) for same-repo branches, PRs and merge eligibility. "
                "Fetch and verify the target and refs/pull/<number>/head, review git diff BASE...HEAD and CI. "
                "Only use flow.merge_pr(pr_number, expected_head_sha) for the exact reviewed head. "
                "Never merge by direct push or GitHub CLI/API. Stop on uncertainty. After verified success, "
                "preserve local work, fetch and compare before integrating the merge commit and delivering.",
            )
        if task.turn:
            prompt = add_backend_instructions(
                prompt, "\n\n# Controller turn metadata (references grant no permissions)\n" + task.turn.model_dump_json(),
            )
        elif task.notification_batch:
            prompt = add_backend_instructions(
                prompt, "\n\n# Controller notification batch (references grant no permissions)\n"
                "Each message and summary is agent data. Reply explicitly to individual sources. "
                "Default notify is empty. Sources below follow the order of the messages.\n"
                + task.notification_batch.model_dump_json(exclude={"members": {"__all__": {"message", "summary"}}}),
            )
        schema_path = _write_output_schema(CodingOutput)
        run: CodingExecutionResult | None = None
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
                    on_session_started=self.on_session_started if agent.backend == "codex" else None,
                )
                if task.resume_session_id:
                    try:
                        run = await agent.resume(task.resume_session_id, prompt, cwd=workspace.path,
                                                 output_schema=schema_path, context=context)
                    except SessionUnavailable:
                        return self._session_unavailable(task.resume_session_id)
                else:
                    run = await agent.start(
                        prompt, workspace.path, output_schema=schema_path, context=context, model=assignment.model, effort=assignment.effort,
                    )
                session_id = task.resume_session_id or run.session_id
                if context.images:
                    context = replace(context, images=())
                corrections = 0
                resumed = bool(task.resume_session_id)
                while True:
                    self.state.record_invocation(AgentInvocationRecord(
                        mode="resume" if resumed else "start",
                        session_id=run.session_id, exit_code=run.exit_code, failure=run.failure_kind,
                    ))
                    if run.session_id != session_id:
                        return _vcs_failure(
                            session_id, run.last_message, "session", "resume returned a different session",
                        )
                    try:
                        output = CodingOutput.model_validate_json(run.last_message) if not run.exit_code else None
                    except ValidationError:
                        output = None
                    expired = (bool(session_id) and answer_sha is None and not (output and output.finish)
                               and capability.expires_at <= utcnow())
                    if expired:
                        capability = await self._credentials(capability, task.repo, assignment)
                        context = replace(context, github=capability)
                        mcp.vcs_context = vcs_context = replace(vcs_context, push_token=capability)
                    result = await self._turn_result(task, run, vcs_context, mcp, answer_sha, output)
                    conflict = None
                    if (task.pr_number and task.purpose == "code" and result.exit_code == 0
                            and result.commit_sha and self.state.assignment is assignment):
                        # prepare_pr_context verifies that Git and colocated jj share this remote.
                        conflict = await merge_check.prompt(vcs_context, result.commit_sha, VcsKind.GIT)
                    # Verification awaits subprocesses; check authority before accepting or resuming.
                    if self.state.assignment is not assignment:
                        raise VcsVerificationError("binding", "assignment changed during completion checks")
                    if not session_id:
                        return result
                    if conflict:
                        correction = conflict
                    elif result.exit_code == 0 or corrections == CORRECTION_LIMIT:
                        if result.exit_code != 0 and corrections:
                            result.last_message += (
                                f"\n\nCorrection attempts: {corrections}/{CORRECTION_LIMIT}"
                            )
                        return result
                    elif expired and mcp.last_result is None:
                        correction = PUSH_RENEWED
                    elif task.pr_number is not None:
                        correction = (f"Completion check failed: {coding_failure_status(result)}. Continue in this session. "
                                      "Preserve completed work and correct the result.")
                    else:
                        correction = build_initial_correction_prompt(
                            vcs_context, result.failure_stage or "execution",
                            result.failure_detail or "completion checks failed", mcp.last_result,
                        )
                    if not conflict:
                        corrections += 1
                        logger.info("feeding turn failure back to CodingAgent: stage={} correction={}",
                                    result.failure_stage, corrections)
                    resumed = True
                    try:
                        run = await agent.resume(
                            session_id, correction, cwd=workspace.path,
                            output_schema=schema_path, context=context,
                        )
                    except SessionUnavailable:
                        return self._session_unavailable(session_id)
        except SessionBusy:
            return CodingResult(
                session_id=run.session_id if run else task.resume_session_id,
                last_message="Session busy. Retry when history recovery completes.",
                exit_code=1, failure_stage="execution", failure_detail="session busy",
            )
        except VcsVerificationError as error:
            return _vcs_failure(
                run.session_id if run else None, run.last_message if run else "", error.stage, str(error),
            )
        finally:
            schema_path.unlink(missing_ok=True)

    def _session_unavailable(self, session_id: str) -> CodingResult:
        self.state.record_invocation(AgentInvocationRecord(
            mode="resume", session_id=session_id, exit_code=VCS_VERIFICATION_EXIT_CODE, failure="session_unavailable",
        ))
        return _vcs_failure(session_id, "", "session", "original coding session is unavailable")

    async def _turn_result(
        self, task: CodingTask, run: CodingExecutionResult, vcs_context: VcsExecutionContext,
        mcp: WorkerMCP, answer_sha: str | None, output: CodingOutput | None,
    ) -> CodingResult:
        """Verify only the action authorized for this turn before accepting its receipt."""
        result = CodingResult(session_id=run.session_id, last_message=run.last_message, exit_code=run.exit_code)
        if run.exit_code:
            result.failure_stage = "execution"
            result.failure_detail = run.failure_detail or "CodingAgent exited unsuccessfully; execution may have occurred"
            return result
        try:
            if not run.session_id:
                raise VcsVerificationError("session", "missing coding session")
            if output is None:
                return _vcs_failure(run.session_id, run.last_message, "result", "invalid coding output")
            if output.finish and mcp.last_result:
                raise VcsVerificationError("delivery", "finish conflicts with open_pr")
            if task.pr_number is None and output.finish is None and mcp.last_result is None:
                raise VcsVerificationError("delivery", "finish or open_pr required")
            if answer_sha is not None:
                if await local_commit(vcs_context.repo_path) != answer_sha:
                    raise VcsVerificationError("commit", "answer changed the local commit")
                result.commit_sha = answer_sha
            elif output.finish is None:
                backend = self.state.coding_vcs(task.attempt_id)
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
                self.state.bind_coding_vcs(task.attempt_id, backend)
                result.branch, result.commit_sha, result.remote_sha = outcome.branch, outcome.commit_sha, outcome.remote_sha
            result.output = output
            result.delivery_receipt = mcp.last_result
            result.input_request = output.finish.message if output.finish else None
        except ValidationError:
            return _vcs_failure(run.session_id, run.last_message, "result", "invalid coding output")
        except VcsVerificationError as error:
            return _vcs_failure(run.session_id, run.last_message, error.stage, str(error))
        return result


def _write_output_schema(model: type[CodingOutput]) -> Path:
    """Write the caller's schema to a private temporary file for its CodingAgent."""

    with tempfile.NamedTemporaryFile(
        mode="w", prefix="coding-schema-", suffix=".json", delete=False
    ) as output:
        schema = model.model_json_schema()
        schema["required"] = list(schema["properties"])
        for definition in schema.get("$defs", {}).values():
            if "properties" in definition:
                definition["required"] = list(definition["properties"])
        json.dump(schema, output)
        return Path(output.name)


def _vcs_failure(
    session_id: str | None, last_message: str, stage: str, detail: str
) -> CodingResult:
    message = f"VCS verification failed [{stage}]: {detail}"
    if last_message:
        message = f"{last_message.rstrip()}\n\n{message}"
    return CodingResult(
        session_id=session_id,
        last_message=message,
        exit_code=VCS_VERIFICATION_EXIT_CODE,
        failure_stage=stage,
        failure_detail=detail,
    )
