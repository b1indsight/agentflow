"""One connection-owned inference slot, observed without blocking the session driver."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Protocol

from loguru import logger

from app.communication.session import Session
from app.contracts.protocol.ask import InferenceArguments, InferenceReceipt, InferenceStop
from app.contracts.protocol.common import result_header
from app.contracts.protocol.execution import ExecuteResult
from app.contracts.protocol.messages import (
    ServerMessageUnion,
    WorkerMessageUnion,
)
from app.domain.inference_models import (
    InferenceError,
    InferenceFailure,
    InferenceOutput,
    InferenceTask,
)
from app.domain.models import CodingBackend
from app.worker.async_utils import shield_join


class WorkerInference(Protocol):
    """Worker-side inference execution with optional per-dispatch backend and model overrides."""

    async def infer(
        self, task: InferenceTask, *, coding_agent: CodingBackend | None = None,
        model: str | None = None, effort: str | None = None,
    ) -> InferenceOutput: ...


class WorkerInferenceCallbacks:
    """Own one inference slot, shared by native workers and the infer-only local endpoint.

    Connection callbacks authorize epochs and cancellation controls; this callback owns
    provider execution and must be closed and joined before its connection is replaced.
    """

    def __init__(
        self,
        *,
        session: Session[ServerMessageUnion, WorkerMessageUnion],
        inference: WorkerInference,
        send_result: Callable[[ExecuteResult], Awaitable[None]],
    ) -> None:
        self.session = session
        self.inference = inference
        self.send_result = send_result
        self._call: InferenceArguments | None = None
        self._task: asyncio.Task[ExecuteResult] | None = None
        self._cancel_requested = False

    @staticmethod
    def _reply(call: InferenceArguments, receipt: InferenceReceipt) -> ExecuteResult:
        return ExecuteResult(
            **result_header(call.task.input.request_id), method="worker.execute",
            job_id=call.job_id, assignment_token=call.assignment_token, result=receipt,
        )

    async def start(self, call: InferenceArguments) -> None:
        if self._task is not None:
            await self.send_result(self._reply(call, InferenceReceipt(failure=InferenceFailure(code="busy"))))
            return
        self._call = call
        self._cancel_requested = False
        self._task = asyncio.create_task(self._run(call))
        self.session.watch("inference", self._outcome, self._finished)

    def cancel_job(self, message: InferenceStop) -> None:
        """Signal only the matching slot; its observer replies after provider cleanup joins.

        Keep the driver available for coding messages while cancellation drains child IO.
        Duplicate controls must not interrupt a provider already performing cleanup.
        """
        call, task = self._call, self._task
        if call is None or task is None or (message.job_id, message.assignment_token) != (
            call.job_id, call.assignment_token
        ):
            return
        self._cancel_requested = True
        if not task.cancelling():
            task.cancel()

    @property
    def current(self) -> InferenceArguments | None:
        return self._call

    async def _run(self, call: InferenceArguments) -> ExecuteResult:
        try:
            output = await self.inference.infer(
                call.task.input, coding_agent=call.coding_agent, model=call.model, effort=call.effort,
            )
            return self._reply(call, InferenceReceipt(output=output))
        except InferenceError as error:
            failure = error.failure
        except Exception as error:  # noqa: BLE001 — keep native diagnostics off the wire.
            logger.warning("native inference failed: {}", type(error).__name__)
            failure = InferenceFailure(code="backend_error")
        return self._reply(call, InferenceReceipt(failure=failure))

    def _cancelled_result(self) -> ExecuteResult:
        assert self._call is not None
        return self._reply(self._call, InferenceReceipt(failure=InferenceFailure(code="cancelled")))

    async def _outcome(self) -> ExecuteResult:
        assert self._task is not None
        try:
            return await asyncio.shield(self._task)
        except asyncio.CancelledError:
            if not self._task.cancelled():
                raise  # Cancelling an observer never owns the provider's lifetime.
            return self._cancelled_result()

    async def _finished(self, result: ExecuteResult) -> None:
        await self.send_result(self._cancelled_result() if self._cancel_requested else result)
        self._call = None
        self._task = None

    async def aclose(self) -> None:
        task = self._task
        if task is None:
            return
        if not task.cancelling():
            task.cancel()
        try:
            _, cancelled = await shield_join(task)
        finally:
            self._call = None
            self._task = None
        if cancelled:
            raise asyncio.CancelledError
