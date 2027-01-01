"""Process-owned OTLP tracing and per-operation W3C context propagation."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from threading import Thread
from typing import TYPE_CHECKING, Literal

from loguru import logger
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF, ParentBased, TraceIdRatioBased
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from app.domain.tracing import TraceId, valid_trace_id

if TYPE_CHECKING:
    from app.domain.models import Job

_propagator = TraceContextTextMapPropagator()
_tracer: trace.Tracer | None = None
_root_id: ContextVar[int | None] = ContextVar("agentflow_root_id", default=None)


class ExecutionIds(RandomIdGenerator):
    """Supply the stored identity for SDK roots, leaving span IDs local and random."""

    def generate_trace_id(self) -> int:
        return _root_id.get() or super().generate_trace_id()


def _provider(role: str) -> TracerProvider | None:
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
    if not endpoint or os.getenv("OTEL_SDK_DISABLED", "").lower() == "true":
        return None
    ratio = float(os.getenv("AGENTFLOW_OTEL_SAMPLE_RATIO", "1"))
    if ratio == 0:
        # Propagate an unsampled decision even to a worker sampling all new roots.
        return TracerProvider(
            id_generator=ExecutionIds(), sampler=ALWAYS_OFF, resource=Resource({}), shutdown_on_exit=False,
        )
    if not 0 < ratio <= 1:
        raise ValueError("Invalid sampling ratio")
    # Resource.create also detects command lines, paths and arbitrary environment tags.
    resource = {"service.name": f"agentflow-{role}"}
    for pair in os.getenv("OTEL_RESOURCE_ATTRIBUTES", "").split(","):
        key, _, value = pair.strip().partition("=")
        if key in {"deployment.environment.name", "deployment.id"} and re.fullmatch(
            r"[A-Za-z0-9_.-]{1,128}", value
        ):
            resource[key] = value
    provider = TracerProvider(
        id_generator=ExecutionIds(), resource=Resource(resource), sampler=ParentBased(TraceIdRatioBased(ratio)),
        shutdown_on_exit=False,
    )
    provider.add_span_processor(BatchSpanProcessor(
        OTLPSpanExporter(endpoint=endpoint, timeout=2),
        max_queue_size=2048, max_export_batch_size=128, schedule_delay_millis=1000,
    ))
    return provider


def _shutdown(provider: TracerProvider) -> None:
    try:
        provider.shutdown()
    except Exception:  # noqa: BLE001 - isolate SDK and exporter failures
        logger.bind(event="trace_export_failed").warning("")


@contextmanager
def tracing(role: Literal["serve", "worker"]) -> Iterator[None]:
    """Own the process provider for the service lifetime, including a bounded drain."""
    global _tracer
    provider = None
    try:
        provider = _provider(role)
        if provider is not None:
            _tracer = provider.get_tracer("agentflow")
    except Exception:  # noqa: BLE001 - isolate SDK and exporter failures
        logger.bind(event="trace_setup_failed").warning("")
    try:
        yield
    finally:
        if provider is not None:
            _tracer = None
            # The SDK's shutdown may wait 30s even with a short HTTP timeout.
            drain = Thread(target=_shutdown, args=(provider,), daemon=True)
            try:
                drain.start()
                drain.join(timeout=2)
            except RuntimeError:
                logger.bind(event="trace_export_failed").warning("")
            else:
                if drain.is_alive():
                    logger.bind(event="trace_export_failed", reason_code="timeout").warning("")


def remote_parent(traceparent: str | None) -> Context:
    """Start from an empty context for every transport item, even within a mixed batch."""
    return _propagator.extract({"traceparent": traceparent} if traceparent else {}, context=Context())


def current_traceparent() -> str | None:
    """Propagate sampling decisions, excluding tracestate and baggage."""
    if _tracer is None:
        return None
    carrier: dict[str, str] = {}
    _propagator.inject(carrier)
    return carrier.get("traceparent")


def log_ids(owner: str | int | None) -> dict[str, str]:
    """Return IDs from the active sampled SDK span only, never from logging extras."""
    context = trace.get_current_span().get_span_context()
    if _tracer is None or not context.is_valid or not context.trace_flags.sampled:
        return {}
    trace_id = trace.format_trace_id(context.trace_id)
    if owner is not None and owner != trace_id:
        return {}
    return {"trace_id": trace_id, "span_id": trace.format_span_id(context.span_id)}


def _start(
    operation: str, attributes: dict[str, str | int | bool], trace_id: TraceId | None, parent: Context | None = None,
) -> trace.Span:
    if _tracer is None:
        return trace.INVALID_SPAN
    upstream = trace.get_current_span(parent).get_span_context()
    identity = None
    if trace_id is not None:
        # Ledger writes supply a raw database column. Bad metadata must not abort a transaction.
        if not valid_trace_id(trace_id):
            return trace.INVALID_SPAN
        identity = int(trace_id, 16)
        attributes["agentflow.trace_id"] = trace_id
        if upstream.is_valid and upstream.trace_id != identity:
            # A different Flow can be active locally or arrive in a stale wire context.
            parent = Context()
            attributes["agentflow.context_missing"] = True
    if operation != "dispatch" and parent is not None and not upstream.is_valid:
        attributes["agentflow.context_missing"] = True
    # The SDK asks the generator synchronously only when no valid parent exists.
    token = _root_id.set(identity)
    try:
        return _tracer.start_span(f"agentflow.{operation}", context=parent, attributes=attributes)
    except Exception:  # noqa: BLE001 - isolate SDK and exporter failures
        logger.bind(event="trace_setup_failed").warning("")
        return trace.INVALID_SPAN
    finally:
        _root_id.reset(token)


def _end(span: trace.Span, *, committed: bool | None = None) -> None:
    try:
        if committed is not None:
            span.set_attribute("agentflow.committed", committed)
            span.set_status(trace.StatusCode.OK if committed else trace.StatusCode.ERROR)
        span.end()
    except Exception:  # noqa: BLE001 - isolate SDK and exporter failures
        logger.bind(event="trace_export_failed").warning("")


class TransactionSpans:
    """Hold fact spans until the outer transaction commits or their savepoint rolls back."""

    def __init__(self) -> None:
        self._pending: list[trace.Span] = []

    def transition(
        self, trace_id: TraceId, flow_id: int, attempt_id: int, version: int, event: str, job_id: int | None,
    ) -> None:
        """Capture the current parent without changing the context of other facts."""
        if _tracer is None:
            return
        attributes: dict[str, str | int | bool] = {
            "agentflow.operation": "transition", "agentflow.flow_id": flow_id,
            "agentflow.attempt_id": attempt_id, "agentflow.version": version, "agentflow.event": event,
        }
        if job_id is not None:
            attributes["agentflow.job_id"] = job_id
        span = _start("transition", attributes, trace_id)
        if span.is_recording():
            self._pending.append(span)

    def finish(self, parent: TransactionSpans | None, committed: bool) -> None:
        """Releasing a savepoint transfers its spans, without asserting durability."""
        if committed and parent is not None:
            parent._pending.extend(self._pending)
        else:
            for span in self._pending:
                _end(span, committed=committed)
        self._pending.clear()


@contextmanager
def execution_span(
    operation: str, *, job: Job | None = None, trace_id: TraceId | None = None, flow_id: int | None = None,
    attempt_id: int | None = None, job_id: int | None = None, parent: Context | None = None,
    replay: bool = False,
) -> Iterator[trace.Span]:
    """Use static operation names and verified IDs. Omit parent for a local child.

    Supply the stored Job or trace_id to keep the Flow identity across roots.
    Pass Context() for a dispatch root or remote_parent(value) for a wire boundary.
    TransactionSpans tracks the outcome of any nested ledger writes independently.
    """
    if _tracer is None:
        yield trace.INVALID_SPAN
        return
    attributes: dict[str, str | int | bool] = {"agentflow.operation": operation}
    if job is not None:
        trace_id = job.trace_id
        flow_id, attempt_id, job_id = job.flow_id, job.attempt_id, job.id
        attributes["agentflow.dispatch_attempt"] = job.attempt
        if job.attempt > 1:
            attributes["agentflow.retry"] = True
    for key, value in (("flow_id", flow_id), ("attempt_id", attempt_id), ("job_id", job_id)):
        if value is not None:
            attributes[f"agentflow.{key}"] = value
    if replay:
        attributes["agentflow.replay"] = True
    span = _start(operation, attributes, trace_id, parent)
    # The SDK's automatic exception event and status include the exception text.
    try:
        with trace.use_span(span, record_exception=False, set_status_on_exception=False):
            yield span
    except BaseException:
        span.set_status(trace.StatusCode.ERROR)
        raise
    finally:
        _end(span)
