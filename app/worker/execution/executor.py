"""Execute protocol tasks against worker-local agents and workspaces."""

from __future__ import annotations

import json
import subprocess
import tempfile
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path

from loguru import logger
from pydantic import BaseModel, ConfigDict, ValidationError

from app.contracts.protocol import (
    ArchiveResult,
    ArchiveTask,
    AssignmentArguments,
    AssignmentSecret,
    ExecutionResult,
    ExecutionTask,
    InitialTask,
    InitialTaskResult,
    PushSecret,
    RevisionExecutionRecord,
    RevisionTask,
    RevisionTaskResult,
)
from app.domain.models import (
    CodingExecutionContext,
    CodingExecutionResult,
    GitHubCapability,
    RevisionCodingOutput,
    SessionUnavailable,
    VcsKind,
    utcnow,
)
from app.worker.coding_agent import CodingAgent
from app.worker.execution.credentials import push_redactions
from app.worker.execution.gh import require_gh
from app.worker.execution.prompts import (
    build_initial_correction_prompt,
    build_initial_prompt,
    build_revision_prompt,
    build_revision_retry_prompt,
)
from app.worker.execution.skills import clear_skill_links, link_skills
from app.worker.execution.vcs import (
    PendingLocalWork,
    UnpublishedCommit,
    VcsExecutionContext,
    VcsVerificationError,
    agent_guidance,
    local_commit,
    prepare_revision_context,
    prepare_vcs_context,
    revalidate_revision_context,
    verify_revision_outcome,
    verify_vcs_outcome,
)
from app.worker.execution.workspaces import RepositoryWorkspaces
from app.worker.state.execution import ExecutionState, ExecutionStateError
from app.worker.transport.mcp import FlowToolCaller, WorkerMCP

VCS_VERIFICATION_EXIT_CODE = 65
INITIAL_CORRECTION_LIMIT = 2


class InitialCodingOutput(BaseModel):
    """Strict structured result required from an INITIAL CodingAgent run."""

    model_config = ConfigDict(extra="forbid")

    summary: str
    vcs_backend_used: VcsKind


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
        renew: Callable[[AssignmentArguments], Awaitable[PushSecret]] | None = None,
    ) -> None:
        self.worker_root = worker_root
        self.code_agent = code_agent
        self.worker_id = worker_id
        self.state = state
        self.renew = renew
        if workspaces.root != worker_root.absolute() or workspaces.worker_id != worker_id:
            raise ValueError("shared workspace pool belongs to another worker/root")
        self.workspaces = workspaces

    async def execute(
        self, task: ExecutionTask, secret: AssignmentSecret | None = None,
        *, tool_caller: FlowToolCaller
    ) -> ExecutionResult:
        """Use the execution owner's tool caller, independent of the current connection."""
        if isinstance(task, ArchiveTask):
            if (self.worker_id != task.worker_id
                    or task.repo_identity != f"{self.worker_id}:{task.repo}"):
                raise ValueError("archive repository identity does not match worker")
            binding = self.state.verify_cleanup(task)
            record = self.state.load()
            assert record is not None
            cleanup = await self.workspaces.release(
                binding, job_id=record.job_id, token=record.assignment_token,
            )
            return ArchiveResult(**task.model_dump(), cleanup=cleanup)

        scope = push_redactions.set(self.state.push_tokens)
        try:
            if isinstance(task, InitialTask):
                result: InitialTaskResult | RevisionTaskResult = await self._initial(task, secret, tool_caller)
            else:
                result = await self._revision(task, secret)
        finally:
            push_redactions.reset(scope)
        try:
            record = self.state.load()
            if record is not None and record.workspace is not None:
                result.workspace_diff = await self.workspaces.diff(record.workspace)
        except (OSError, ExecutionStateError, VcsVerificationError, subprocess.CalledProcessError) as error:
            # Display metadata must not turn a completed coding task into a failure.
            logger.debug("workspace diff unavailable after execution: {}", type(error).__name__)
        return result

    async def _credentials(
        self, secret: AssignmentSecret | None, repository: str, assignment: AssignmentArguments | None,
    ) -> GitHubCapability:
        if secret is None or secret.push.repository != repository:
            raise VcsVerificationError("capability", "push credential is missing or belongs to another repository")
        push = secret.push
        if push.expires_at.tzinfo is None:
            raise VcsVerificationError("capability", "push credential has no expiry timezone")
        self.state.push_tokens.add(push.token)
        if push.expires_at <= utcnow():
            if self.renew is None or assignment is None or self.state.assignment is not assignment:
                raise VcsVerificationError("capability", "push credential renewal unavailable")
            push = await self.renew(assignment)
            if (self.state.assignment is not assignment or push.repository != repository
                    or push.bot_login != secret.push.bot_login or push.bot_user_id != secret.push.bot_user_id
                    or push.expires_at.tzinfo is None or push.expires_at <= utcnow()):
                raise VcsVerificationError("capability", "invalid renewed push credential")
            self.state.push_tokens.add(push.token)
        # Git credentials are line-delimited; never let a malformed grant inject another field.
        if not all("!" <= c <= "~" for c in push.token.get_secret_value()):
            raise VcsVerificationError("capability", "invalid push credential")
        capability = GitHubCapability(push.token, repository, push.expires_at, push.bot_login, push.bot_user_id)
        require_gh(capability, repository)
        return capability

    async def _initial(
        self, task: InitialTask, secret: AssignmentSecret | None, tool_caller: FlowToolCaller,
    ) -> InitialTaskResult:
        if task.repo_identity != f"{self.worker_id}:{task.repo}":
            return _vcs_failure(None, "", "binding", "repo identity does not match worker")
        try:
            assignment = self.state.assignment
            if assignment is None or assignment.task != task:
                raise VcsVerificationError("binding", "initial assignment target is missing")
            model = assignment.model
            effort = assignment.effort
            capability = await self._credentials(secret, task.repo, assignment)
            if task.previous_head_sha:
                binding = self.workspaces.lookup(task.repo, task.flow_id)
                if (binding.slot_id, binding.generation) != (assignment.workspace, assignment.generation):
                    raise VcsVerificationError("binding", "continuation workspace changed")
            else:
                binding = await self.workspaces.claim(
                    task.repo, task.flow_id, assignment.workspace, assignment.generation,
                    base_branch=task.base_branch, remote=task.remote, push_token=capability,
                )
            self.state.bind_workspace(binding)
            workspace = self.workspaces.path(binding)
            pending_work = ""
            if task.previous_head_sha:
                try:
                    baseline = await prepare_revision_context(workspace, task.branch, task.previous_head_sha, capability)
                except PendingLocalWork as error:
                    if not task.resume_session_id:
                        raise
                    baseline = await prepare_revision_context(
                        workspace, task.branch, task.previous_head_sha, capability, explicit_retry=True,
                    )
                    pending_work = f"Worker check: {error}. Reconcile the existing work with the remote tip. "
                vcs_context = replace(baseline, require_new_commit=False)
            else:
                vcs_context = replace(await prepare_vcs_context(workspace, task.branch, remote=task.remote),
                                      push_token=capability)
            await self.workspaces.configure_git_identity(
                binding, capability.bot_login, capability.bot_user_id,
            )
            if not task.previous_head_sha:
                receipt = self.workspaces.skill_receipt(binding)
                clear_skill_links(workspace, receipt)
                async with self.workspaces.skills.acquire() as checkout:
                    if checkout is not None:
                        await link_skills(checkout, workspace, task.task_content, self.code_agent, model, effort, receipt)
        except VcsVerificationError as error:
            return _vcs_failure(task.resume_session_id, "", error.stage, str(error))
        except OSError:
            return _vcs_failure(task.resume_session_id, "", "bootstrap", "repository filesystem preparation failed")
        prompt = build_initial_prompt(
            task.task_content,
            (f"{pending_work}Continue on the existing pushed branch {task.branch}. Push any new changes; "
             "if no changes are needed, keep the current commit." if task.previous_head_sha
             else agent_guidance(task.branch, remote=task.remote)),
        )
        schema_path = _write_output_schema(InitialCodingOutput)
        run: CodingExecutionResult | None = None
        try:
            async with WorkerMCP(tool_caller, vcs_context) as mcp:
                context = CodingExecutionContext(
                    github=capability, mcp_url=mcp.url, mcp_token=mcp.token, images=tuple(task.images),
                )
                if task.resume_session_id:
                    try:
                        run = await self.code_agent.resume(task.resume_session_id, prompt, cwd=workspace,
                                                           output_schema=schema_path, context=context)
                    except SessionUnavailable:
                        return _vcs_failure(task.resume_session_id, "", "session", "original coding session is unavailable")
                else:
                    run = await self.code_agent.start(
                        prompt, workspace, output_schema=schema_path, context=context, model=model, effort=effort,
                    )
                session_id = task.resume_session_id or run.session_id
                corrections = 0
                while True:
                    if run.session_id != session_id:
                        return _vcs_failure(
                            session_id, run.last_message, "session", "resume returned a different session",
                        )
                    result = await self._initial_result(run, vcs_context, mcp)
                    recovery = ""
                    if result.exit_code and session_id and capability.expires_at <= utcnow():
                        capability = await self._credentials(secret, task.repo, assignment)
                        context = replace(context, github=capability)
                        mcp.vcs_context = vcs_context = replace(vcs_context, push_token=capability)
                        result = await self._initial_result(run, vcs_context, mcp)
                        if (result.exit_code and corrections < INITIAL_CORRECTION_LIMIT
                                and mcp.last_result is None and mcp.input_request is None):
                            recovery, _ = await _push_recovery(vcs_context, run, revision=False)
                    # Verification awaits subprocesses; check authority before accepting or resuming.
                    if self.state.assignment is not assignment or self.workspaces.lookup(task.repo, task.flow_id) != binding:
                        raise VcsVerificationError("binding", "assignment changed during completion checks")
                    if (result.exit_code == 0 or not session_id
                            or corrections == INITIAL_CORRECTION_LIMIT):
                        if result.exit_code != 0 and corrections:
                            result.last_message += (
                                f"\n\nCorrection attempts: {corrections}/{INITIAL_CORRECTION_LIMIT}"
                            )
                        return result
                    correction = build_initial_correction_prompt(
                        vcs_context, result.failure_stage or "execution",
                        result.failure_detail or "completion checks failed", mcp.last_result,
                    )
                    if recovery:
                        correction += "\n" + recovery
                    corrections += 1
                    logger.info("feeding INITIAL failure back to CodingAgent: stage={} correction={}",
                                result.failure_stage, corrections)
                    try:
                        run = await self.code_agent.resume(
                            session_id, correction, cwd=workspace,
                            output_schema=schema_path, context=context,
                        )
                    except SessionUnavailable:
                        return _vcs_failure(
                            session_id, run.last_message, "session", "original coding session is unavailable",
                        )
        except VcsVerificationError as error:
            return _vcs_failure(
                run.session_id if run else None, run.last_message if run else "", error.stage, str(error),
            )
        finally:
            schema_path.unlink(missing_ok=True)

    @staticmethod
    async def _initial_result(
        run: CodingExecutionResult, vcs_context: VcsExecutionContext, mcp: WorkerMCP,
    ) -> InitialTaskResult:
        """Check each turn against the original baseline and the confirmed delivery."""
        tool_call_id, tool_result = mcp.last_call_id, mcp.last_result
        tool_vcs_outcome = mcp.last_vcs_outcome
        if run.exit_code != 0:
            return InitialTaskResult(
                session_id=run.session_id,
                last_message=run.last_message,
                exit_code=run.exit_code,
                failure_stage="execution",
                failure_detail=(run.failure_detail
                                or "CodingAgent exited unsuccessfully; execution may have occurred"),
            )
        if not run.session_id:
            return _vcs_failure(None, run.last_message, "session", "missing coding session")
        try:
            output = InitialCodingOutput.model_validate_json(run.last_message)
        except ValidationError:
            # Validation errors include raw input, which may contain credentials.
            return _vcs_failure(run.session_id, run.last_message, "result", "missing VCS backend")
        try:
            outcome = await verify_vcs_outcome(vcs_context, output.vcs_backend_used)
        except VcsVerificationError as error:
            return _vcs_failure(run.session_id, run.last_message, error.stage, str(error))
        if mcp.input_request is None and (tool_call_id is None or tool_result is None):
            return _vcs_failure(
                run.session_id,
                run.last_message,
                "delivery",
                "CodingAgent did not complete flow.open_pr or flow.request_user_input",
            )
        if tool_result is not None and (tool_vcs_outcome != outcome or tool_result.head_sha != outcome.commit_sha):
            return _vcs_failure(
                run.session_id,
                run.last_message,
                "delivery",
                "VCS outcome changed after flow.open_pr",
            )
        logger.info(
            "verified CodingAgent VCS outcome: backend={} branch={} commit={}",
            outcome.backend,
            outcome.branch,
            outcome.commit_sha,
        )
        return InitialTaskResult(
            session_id=run.session_id,
            last_message=run.last_message,
            exit_code=run.exit_code,
            vcs_backend=outcome.backend,
            branch=outcome.branch,
            commit_sha=outcome.commit_sha,
            remote_sha=outcome.remote_sha,
            pushed=True,
            open_pr_call_id=tool_call_id,
            delivery_receipt=tool_result,
            input_request=mcp.input_request,
        )

    async def _revision(
        self, task: RevisionTask, secret: AssignmentSecret | None,
    ) -> RevisionTaskResult:
        """Resume with fresh credentials, falling back once only after proven non-execution."""
        result = RevisionTaskResult(
            batch_id=task.batch_id, feedback_refs=list(task.feedback), flow_id=task.flow_id,
            attempt_id=task.attempt_id, previous_session_id=task.session_id,
            session_id=task.session_id, session_generation=task.session_generation,
            mode="resume" if task.session_id else "fallback", last_message="", exit_code=65,
        )
        schema_path: Path | None = None
        assignment = self.state.assignment
        model = assignment.model if assignment is not None else None
        effort = assignment.effort if assignment is not None else None
        try:
            if task.repo_identity != f"{self.worker_id}:{task.repo}":
                raise VcsVerificationError("binding", "repo identity does not match worker")
            capability = await self._credentials(secret, task.repo, assignment)
            binding = self.workspaces.lookup(task.repo, task.flow_id)
            self.state.bind_workspace(binding)
            workspace = self.workspaces.path(binding)
            context = CodingExecutionContext(github=capability, images=tuple(task.images))
            if task.retry_status is not None and not task.session_id:
                raise VcsVerificationError("session", "original coding session is missing")
            answer_sha = await local_commit(workspace) if task.purpose == "answer" else None
            vcs_context = None if answer_sha is not None else await prepare_revision_context(
                workspace, task.branch, task.previous_head_sha or task.expected_head_sha,
                capability, explicit_retry=task.retry_status is not None,
            )
            if vcs_context is not None:
                result.baseline_sha = vcs_context.jj_ancestor_sha or vcs_context.git_base_sha
                await self.workspaces.configure_git_identity(
                    binding, capability.bot_login, capability.bot_user_id,
                )
            if task.retry_status is not None:
                prompt = build_revision_retry_prompt(task.retry_status, task.instruction)
            else:
                prompt = build_revision_prompt(task, baseline_sha=result.baseline_sha)
            schema_path = _write_output_schema(RevisionCodingOutput)
            run = None
            if task.session_id:
                self.state.begin_revision("resume")
                try:
                    run = await self.code_agent.resume(
                        task.session_id, prompt, cwd=workspace, output_schema=schema_path, context=context,
                    )
                except SessionUnavailable:
                    invocation = RevisionExecutionRecord(mode="resume", session_id=task.session_id,
                                                    exit_code=1, failure="session_unavailable")
                    result.invocations = self.state.finish_invocation(invocation)
                    if task.retry_status is not None:
                        raise VcsVerificationError("session", "original coding session is unavailable") from None
                    # A rejection is insufficient if anything changed while resume was attempted.
                    if answer_sha is not None:
                        if await local_commit(workspace) != answer_sha:
                            raise VcsVerificationError("commit", "local commit changed after session rejection")
                    else:
                        assert vcs_context is not None
                        assert result.baseline_sha is not None
                        await revalidate_revision_context(vcs_context, result.baseline_sha)
            if run is None:
                result.mode = "fallback"
                result.session_generation += 1
                self.state.begin_revision("fallback")
                run = await self.code_agent.start(
                    prompt, workspace, output_schema=schema_path, context=context, model=model, effort=effort,
                )
            invocation = RevisionExecutionRecord(mode=result.mode, session_id=run.session_id,
                                            exit_code=run.exit_code)
            result.invocations = self.state.finish_invocation(invocation)
            result.session_id = run.session_id
            result.last_message = run.last_message
            if (vcs_context is not None and capability.expires_at <= utcnow() and run.session_id
                    and (result.mode != "resume" or run.session_id == task.session_id)):
                capability = await self._credentials(secret, task.repo, assignment)
                vcs_context = replace(vcs_context, push_token=capability)
                recovery, published = await _push_recovery(vcs_context, run, revision=True)
                if not published or run.exit_code != 0:
                    if self.state.assignment is not assignment or self.workspaces.lookup(task.repo, task.flow_id) != binding:
                        raise VcsVerificationError("binding", "assignment changed during push recovery")
                    session = run.session_id
                    try:
                        run = await self.code_agent.resume(session, recovery, cwd=workspace, output_schema=schema_path,
                                                           context=replace(context, github=capability))
                    except SessionUnavailable:
                        raise VcsVerificationError("session", "original coding session is unavailable") from None
                    if run.session_id != session:
                        raise VcsVerificationError("session", "resume returned a different session")
                    result.invocations = self.state.finish_invocation(RevisionExecutionRecord(
                        mode="resume", session_id=session, exit_code=run.exit_code, after_push_expiry=True,
                    ))
                    result.last_message = run.last_message
            if run.exit_code != 0:
                result.exit_code = run.exit_code
                result.failure_stage = "execution"
                result.failure_detail = (run.failure_detail
                                         or "CodingAgent exited unsuccessfully; execution may have occurred")
                return result
            try:
                output = RevisionCodingOutput.model_validate_json(run.last_message)
            except ValidationError:
                raise VcsVerificationError("result", "missing strict revision output or session") from None
            if not run.session_id:
                raise VcsVerificationError("result", "missing strict revision output or session")
            if result.mode == "resume" and run.session_id != task.session_id:
                raise VcsVerificationError("session", "resume returned a different session")
            result.output = output
            if answer_sha is not None:
                if await local_commit(workspace) != answer_sha:
                    raise VcsVerificationError("commit", "answer changed the local commit")
                result.vcs_backend = output.vcs_backend_used
                result.commit_sha = answer_sha
            else:
                assert vcs_context is not None
                outcome = await verify_revision_outcome(vcs_context, output.vcs_backend_used)
                result.vcs_backend = outcome.backend
                result.branch = outcome.branch
                result.commit_sha = outcome.commit_sha
                result.remote_sha = outcome.remote_sha
                result.clean_worktree = True
            result.exit_code = 0
        except VcsVerificationError as error:
            result.failure_stage = error.stage
            result.failure_detail = str(error)
        finally:
            if schema_path is not None:
                schema_path.unlink(missing_ok=True)
        return result


async def _push_recovery(context: VcsExecutionContext, run: CodingExecutionResult, *, revision: bool) -> tuple[str, bool]:
    """Read the frozen target with the new credential before suggesting any write."""
    try:
        schema = RevisionCodingOutput if revision else InitialCodingOutput
        backend = schema.model_validate_json(run.last_message).vcs_backend_used
    except ValidationError:
        backend = VcsKind.JJ if (context.repo_path / ".jj").exists() else VcsKind.GIT
    try:
        verify = verify_revision_outcome if revision else verify_vcs_outcome
        await verify(context, backend)
    except UnpublishedCommit:
        instruction = (f"Your push credential was renewed. Push the existing commit on {context.branch} to "
                       f"{context.remote} without force or a new commit. If rejected, report the blocker. "
                       "Then complete the original delivery and return its requested output.")
        return instruction, False
    return "The remote already has the local commit. Do not push again. Return the requested output.", True


def _write_output_schema(model: type[RevisionCodingOutput | InitialCodingOutput]) -> Path:
    """Write the caller's schema to a private temporary file for its CodingAgent."""

    with tempfile.NamedTemporaryFile(
        mode="w", prefix="coding-schema-", suffix=".json", delete=False
    ) as output:
        json.dump(model.model_json_schema(), output)
        return Path(output.name)


def _vcs_failure(
    session_id: str | None, last_message: str, stage: str, detail: str
) -> InitialTaskResult:
    message = f"VCS verification failed [{stage}]: {detail}"
    if last_message:
        message = f"{last_message.rstrip()}\n\n{message}"
    return InitialTaskResult(
        session_id=session_id,
        last_message=message,
        exit_code=VCS_VERIFICATION_EXIT_CODE,
        failure_stage=stage,
        failure_detail=detail,
    )
