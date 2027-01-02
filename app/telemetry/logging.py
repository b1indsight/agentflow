"""Sanitized process logging shared by control and workers without database imports."""

from __future__ import annotations

import json
import logging
import re
import sys
from collections import deque
from enum import StrEnum
from typing import TYPE_CHECKING, TextIO

from loguru import logger

from app.domain.tracing import valid_trace_id
from app.telemetry.tracing import log_ids

if TYPE_CHECKING:
    from loguru import Message, Record

    from app.domain.models import Job

EVENTS = {'job_dispatched', 'job_recovered', 'job_result_replayed',
          'job_failed', 'job_started', 'job_result', 'webhook_received', 'webhook_applied',
          'worker_connected', 'worker_disconnected', 'worker_reconnect_failed',
          'snapshot_failed', 'application_log',
          'issue_flow_recovered', 'issue_repair_failed',
          'workspace_provision_failed', 'trace_setup_failed', 'trace_export_failed', 'trace_queue_full'}
REASONS = {'ok', 'execution_failed', 'database_unavailable', 'connection_lost', 'unspecified',
           'invalid_repository', 'workspace_conflict', 'filesystem_error', 'timeout', 'invalid_response'}
RECONNECT_REASONS = {'before_upgrade', 'after_upgrade'}


class ReconnectError(StrEnum):
    """Safe exception labels for worker retries, independent of transport dependencies."""

    STATUS = "InvalidStatus"
    PROXY_STATUS = "InvalidProxyStatus"
    HANDSHAKE = "InvalidHandshake"
    DNS = "gaierror"
    REFUSED = "ConnectionRefusedError"
    RESET = "ConnectionResetError"
    TIMEOUT = "TimeoutError"
    CERTIFICATE = "SSLCertVerificationError"
    TLS = "SSLError"
    OS = "OSError"
    CLOSED = "SessionClosed"
    SESSION_TIMEOUT = "SessionTimeout"
    PROTOCOL = "WorkerProtocolError"
    UNKNOWN = "unknown"


def job_fields(job: Job) -> dict[str, str | int | None]:
    """Use persisted Job ownership even when a newer Attempt has already started."""
    return {'trace_id': job.trace_id, 'flow_id': job.flow_id, 'attempt_id': job.attempt_id,
            'job_id': job.id, 'worker_id': job.assigned_worker_id}


def configure_logging(role: str, output_format: str, output: TextIO | None = None) -> None:
    """Replace sinks: raw messages, exception values and arbitrary extras never reach output."""
    target = output or sys.stdout

    def emit(message: Message) -> None:
        record: Record = message.record
        extra = record['extra']
        event = extra.get('event')
        if not isinstance(event, str) or event not in EVENTS:
            event = 'application_log'
        reconnect = event == 'worker_reconnect_failed'
        reason = extra.get('reason_code')
        reasons = RECONNECT_REASONS if reconnect else REASONS
        row: dict[str, str | int] = {
            'timestamp': record['time'].isoformat(), 'level': record['level'].name,
            'role': role, 'event': event,
            'reason_code': reason if isinstance(reason, str) and reason in reasons else 'unspecified',
            'source': f"{record['name']}:{record['function']}:{record['line']}",
        }
        if valid_trace_id(extra.get('trace_id')):
            row['trace_id'] = extra['trace_id']
        if type(extra.get('attempt_id')) is int and extra['attempt_id'] > 0:
            row['attempt_id'] = extra['attempt_id']
        row.update(log_ids(row.get("trace_id")))
        for key in ('flow_id', 'job_id', 'issue_number', 'protocol_version'):
            if type(extra.get(key)) is int:
                row[key] = extra[key]
        for key in ('delivery_id', 'worker_id', 'epoch'):
            value = extra.get(key)
            if isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9_.:-]{1,200}', value):
                row[key] = value
        repository = extra.get('repository')
        if isinstance(repository, str) and re.fullmatch(
            r'[A-Za-z0-9][A-Za-z0-9_.-]{0,199}/[A-Za-z0-9][A-Za-z0-9_.-]{0,199}', repository
        ):
            row['repository'] = repository
        exception = record['exception']
        if reconnect:
            # Ignore attached exceptions here: even a custom class name can contain secrets.
            kind = extra.get('exception_type')
            row['exception_type'] = (kind if type(kind) is ReconnectError else ReconnectError.UNKNOWN).value
            status = extra.get('http_status')
            if type(status) is int and 100 <= status <= 599:
                row['http_status'] = status
            errno = extra.get('errno')
            if type(errno) is int:
                row['errno'] = errno
        elif exception and exception.type:
            row['exception_type'] = exception.type.__name__
            frames: deque[str] = deque(maxlen=16)
            traceback = exception.traceback
            while traceback is not None:
                # Code identities only: formatted tracebacks also expose source and exception text.
                module = traceback.tb_frame.f_globals.get('__name__')
                function = traceback.tb_frame.f_code.co_name
                if not isinstance(module, str) or not re.fullmatch(r'[A-Za-z0-9_.]{1,200}', module):
                    module = 'unknown'
                if not re.fullmatch(r'[A-Za-z0-9_.<>]{1,200}', function):
                    function = 'unknown'
                frames.append(f'{module}:{function}:{traceback.tb_lineno}')
                traceback = traceback.tb_next
            if frames:
                row['exception_trace'] = '|'.join(frames)
        if output_format == 'json':
            rendered = json.dumps(row, ensure_ascii=True)
        else:
            rendered = ' '.join(f'{key}={value}' for key, value in row.items())
        target.write(rendered + '\n')
        target.flush()

    logger.remove()
    logger.add(emit, format='{message}', backtrace=False, diagnose=False, catch=False)
    # Standard logging also carries third-party HTTP/DSN exception messages.
    class SanitizedHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            def origin(target_record: Record) -> None:
                # Preserve code identity, never arbitrary logger names containing URL/credentials.
                target_record['name'] = record.name if re.fullmatch(r'[A-Za-z0-9_.]{1,200}', record.name) else 'standard_logging'
                target_record['function'] = record.funcName if re.fullmatch(r'[A-Za-z0-9_.<>]{1,200}', record.funcName or '') else 'unknown'
                target_record['line'] = record.lineno
            level: str | int = record.levelno
            try:
                level = logger.level(record.levelname).name
            except ValueError:
                pass  # Custom standard levels retain their numeric severity.
            if record.name.startswith("opentelemetry.") and record.levelno >= logging.WARNING:
                event = "trace_queue_full" if record.msg == "Queue full, dropping %s." else "trace_export_failed"
                logger.patch(origin).bind(event=event).log(level, "")
                return
            logger.patch(origin).opt(exception=record.exc_info).log(level, '')

    logging.basicConfig(handlers=[SanitizedHandler()], level=logging.INFO, force=True)
    for name in ('uvicorn', 'uvicorn.error', 'uvicorn.access'):
        standard = logging.getLogger(name)
        standard.handlers.clear()
        standard.propagate = True
