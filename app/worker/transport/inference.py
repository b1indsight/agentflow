"""One connection-owned inference slot, observed without blocking the session driver."""

from __future__ import annotations

import asyncio
from typing import Protocol

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.communication.session import Session
from app.contracts.protocol.common import result_header
from app.contracts.protocol.inference import InferenceReceipt, InferenceRequest, InferenceResult
from app.contracts.protocol.messages import (
    CancelJob,
    Heartbeat,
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
from app.worker.errors import WorkerProtocolError
from app.worker.transport.framing import WorkerConnectionState, heartbeat_message, worker_payload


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
        connection: WorkerConnectionState,
    ) -> None:
        self.session = session
        self.inference = inference
        self.connection = connection
        self._call: InferenceRequest | None = None
        self._task: asyncio.Task[InferenceResult] | None = None
        self._cancel_requested = False

    def bind(self, routes: Dispatcher[ServerMessageUnion]) -> None:
        routes.register("worker.infer", InferenceRequest, self.on_infer)

    async def on_infer(self, call: InferenceRequest, message: ServerMessageUnion) -> None:
        if not self.connection.connected:
            raise WorkerProtocolError("inference requires completed registration")
        if self._task is not None:
            await self._send(InferenceResult(**result_header(call.message_id), method="worker.infer",
                                             job_id=call.job_id, assignment_token=call.assignment_token,
                                             failure=InferenceFailure(code="busy")))
            return
        self._call = call
        self._cancel_requested = False
        self._task = asyncio.create_task(self._run(call))
        self.session.watch("inference", self._outcome, self._finished)

    def cancel_job(self, message: CancelJob) -> None:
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

    def heartbeat(self) -> Heartbeat | None:
        """Keep an inference-only assignment alive without inventing a coding lease."""
        if self._call is None:
            return None
        return heartbeat_message(self.session.epoch, self._call.job_id, self._call.assignment_token)

    async def _run(self, call: InferenceRequest) -> InferenceResult:
        try:
            output = await self.inference.infer(
                call.arguments.input, coding_agent=call.coding_agent, model=call.model, effort=call.effort,
            )
            return InferenceResult(
                **result_header(call.message_id), method="worker.infer", output=InferenceReceipt(output=output),
                job_id=call.job_id, assignment_token=call.assignment_token,
            )
        except InferenceError as error:
            failure = error.failure
        except Exception as error:  # noqa: BLE001 — keep native diagnostics off the wire.
            logger.warning("native inference failed: {}", type(error).__name__)
            failure = InferenceFailure(code="backend_error")
        return InferenceResult(
            **result_header(call.message_id), method="worker.infer", failure=failure,
            job_id=call.job_id, assignment_token=call.assignment_token,
        )

    def _cancelled_result(self) -> InferenceResult:
        assert self._call is not None
        return InferenceResult(
            **result_header(self._call.message_id), method="worker.infer",
            job_id=self._call.job_id, assignment_token=self._call.assignment_token,
            failure=InferenceFailure(code="cancelled"),
        )

    async def _outcome(self) -> InferenceResult:
        assert self._task is not None
        try:
            return await asyncio.shield(self._task)
        except asyncio.CancelledError:
            if not self._task.cancelled():
                raise  # Cancelling an observer never owns the provider's lifetime.
            return self._cancelled_result()

    async def _send(self, result: InferenceResult) -> None:
        await self.session.send(worker_payload(self.session.epoch, result))

    async def _finished(self, result: InferenceResult) -> None:
        await self._send(self._cancelled_result() if self._cancel_requested else result)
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
