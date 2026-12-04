"""Authenticated, cached Prometheus metrics for the control plane."""

from __future__ import annotations

import asyncio
import itertools
import time
from collections.abc import Iterator

import psycopg
from loguru import logger
from prometheus_client import CollectorRegistry, Counter, generate_latest
from prometheus_client.core import GaugeMetricFamily, Metric

from app.persistence.metrics import Snapshot, read_snapshot

KINDS = ('initial', 'coding', 'triage', 'revision', 'answer', 'archive', 'other')
FAMILIES: dict[str, tuple[tuple[str, ...], tuple[tuple[str, ...], ...]]] = {
    'inbox': (('state',), (('pending', 'processing', 'done', 'blocked', 'other'),)),
    'jobs': (('kind', 'state'), (KINDS, ('queued', 'running', 'done', 'failed', 'other'))),
    'workers': (('state',), (('online', 'busy', 'recovering', 'offline', 'failed', 'other'),)),
    'bindings_active': ((), ()), 'recovery_pending': ((), ()), 'reconcile_due': ((), ()),
    'archive_pending_age_seconds': ((), ()),
    'effects': (('state',), (('pending', 'running', 'retry', 'uncertain', 'succeeded', 'failed', 'skipped', 'other'),)),
    'projects': (('state',), (('pending', 'blocked', 'other'),)),
    'oldest_age_seconds': (('queue',), (('inbox', 'jobs', 'recovery', 'archive', 'reconcile', 'projects', 'other'),)),
    'execution_receipts': (('kind',), (KINDS,)),
    'execution_elapsed_seconds': (('kind',), (KINDS,)),
}


class Metrics:
    """Single-process counters plus atomically replaced persistent-fact gauges."""

    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.snapshot: Snapshot | None = None
        self.updated: float | None = None
        self.started = time.monotonic()
        self.errors = Counter('agentflow_metrics_snapshot_errors', 'Failed background snapshots', registry=self.registry)
        self.webhooks = Counter('agentflow_webhook_requests', 'Process HTTP requests, including redelivery',
                                ['status'], registry=self.registry)
        self.replays = Counter("agentflow_result_replay_observations", "Authenticated recovery of an already applied result", registry=self.registry)
        self.expired = Counter("agentflow_lease_expiry_transitions", "This process changed an expired assignment", ["outcome"], registry=self.registry)
        self.registry.register(self)

    def request(self, status: int) -> None:
        label = str(status) if status in (202, 400, 401, 409, 413, 503) else 'other'
        self.webhooks.labels(label).inc()

    def accept(self, snapshot: Snapshot) -> None:
        self.snapshot, self.updated = snapshot, time.monotonic()

    def failed(self) -> None:
        self.errors.inc()
        logger.bind(event='snapshot_failed', reason_code='database_unavailable').warning('')

    def collect(self) -> Iterator[Metric]:
        snapshot = self.snapshot
        yield GaugeMetricFamily('agentflow_metrics_snapshot_ready', 'Has at least one successful snapshot', value=float(snapshot is not None))
        yield GaugeMetricFamily('agentflow_metrics_snapshot_age_seconds', 'Seconds since last success or process start',
                                value=max(0, time.monotonic() - (self.updated if self.updated is not None else self.started)))
        if snapshot is None:
            return
        for family, (names, allowed) in FAMILIES.items():
            values = dict.fromkeys(itertools.product(*allowed), 0.0)
            for sample in snapshot.samples:
                if sample.family != family or len(sample.labels) != len(names):
                    continue
                labels = tuple(label if label in choices else 'other' for label, choices in zip(sample.labels, allowed, strict=True))
                values[labels] += sample.value
            metric = GaugeMetricFamily(f'agentflow_{family}', f'Persistent snapshot: {family}', labels=names)
            for labels, value in values.items():
                metric.add_metric(labels, value)
            yield metric

    def render(self) -> bytes:
        return generate_latest(self.registry)

    async def run(self, database_url: str, interval: float) -> None:
        """One in-flight query; finish its bounded connection before shutdown."""
        while True:
            task = asyncio.create_task(asyncio.to_thread(read_snapshot, database_url))
            try:
                self.accept(await asyncio.shield(task))
            except asyncio.CancelledError:
                await asyncio.gather(task, return_exceptions=True)
                raise
            except (OSError, psycopg.Error):
                self.failed()
            await asyncio.sleep(interval)
