"""Discover model options from ready coding sessions, without scheduling a job."""

import asyncio
from collections.abc import Iterable
from typing import get_args

from app.communication.gateway import Gateway, Registration
from app.communication.requests import ReplyRejected, server_request_reply
from app.contracts.catalog import MODEL_EFFORTS, CatalogGroup, CatalogModel
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.queries import CatalogQuery, CatalogResult
from app.controler.workers.callbacks import ServerCallbacks
from app.domain.models import CodingBackend


async def _query(peer: Registration[WorkerMessageUnion, ServerMessageUnion]) -> dict[CodingBackend, list[CatalogModel] | None]:
    call = CatalogQuery(**call_header(), method="worker.model_catalog")
    try:
        reply, _ = await server_request_reply(peer, call, CatalogResult, timeout=30)
    except (TimeoutError, ConnectionError, ReplyRejected):
        return {}
    return reply.catalogs


async def read_catalog(
    gateway: Gateway[WorkerMessageUnion, ServerMessageUnion],
    connections: Iterable[ServerCallbacks], *, shared_settings: bool = False,
) -> dict[CodingBackend, CatalogGroup]:
    """Take one live snapshot; do not count a superseded session as a second worker."""
    agents = []
    queries = []
    for worker in sorted(connections, key=lambda w: w.worker_id):
        agent = worker.register.coding_agent
        peer = gateway.get(worker.worker_id)
        if (worker.registered and worker.register.execute and agent is not None
                and peer is not None and peer.session is worker.session):
            agents.append(worker.register.allowed_coding_agents or [agent])
            queries.append(_query(peer))
    replies = await asyncio.gather(*queries)
    groups = {}
    for backend in get_args(CodingBackend.__value__):
        entries = []
        for allowed, reply in zip(agents, replies, strict=True):
            if backend in allowed:
                entries.append(reply.get(backend))
            elif shared_settings and backend == "codex" and "codex-app-server" in allowed:
                entries.append(reply.get("codex-app-server"))
        successful = [entry for entry in entries if entry is not None]
        by_id: dict[str, CatalogModel] = {}
        for models in successful:
            for model in models:
                merged = by_id.setdefault(model.id, model.model_copy(update={"efforts": []}))
                merged.efforts = [level for level in MODEL_EFFORTS if level in merged.efforts or level in model.efforts]
        groups[backend] = CatalogGroup(
            status="unavailable" if not successful else "partial" if len(successful) < len(entries) else "ok",
            models=[by_id[key] for key in sorted(by_id)],
        )
    return groups


async def matching_backends(
    gateway: Gateway[WorkerMessageUnion, ServerMessageUnion], connections: Iterable[ServerCallbacks], model_id: str,
) -> list[CodingBackend]:
    """Find each online backend advertising the exact model ID, once per backend."""
    catalog = await read_catalog(gateway, connections)
    matches = [name for name, group in catalog.items() if any(model.id == model_id for model in group.models)]
    # Preserve CLI routing for model-only requests when both Codex transports are available.
    if "codex" in matches and "codex-app-server" in matches:
        matches.remove("codex-app-server")
    return matches
