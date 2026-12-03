"""Task-lifetime GitHub credentials shared by Worker VCS operations and local CLI children."""

import asyncio
import secrets
import tempfile
from collections.abc import Awaitable, Callable
from contextvars import Token
from datetime import timedelta
from pathlib import Path
from typing import Self

from pydantic import SecretStr

from app.contracts.protocol import PushSecret
from app.domain.models import GitHubCapability, PushCredentialAccess, utcnow
from app.worker.execution.credentials import push_redactions
from app.worker.execution.vcs import VcsVerificationError
from app.worker.execution.workspaces import validate_repository


def _usable_token(token: SecretStr) -> bool:
    # Tokens travel as one ASCII line through both the socket and Git's credential protocol.
    value = token.get_secret_value()
    return bool(value) and all("!" <= c <= "~" for c in value)


class PushCredentialBroker:
    """Open once per assignment. Child processes inherit only ``access`` and fetch on use."""

    def __init__(self, initial: GitHubCapability, renew: Callable[[], Awaitable[PushSecret]]):
        self._capability = initial
        self._renew = renew
        self._pending: asyncio.Task[GitHubCapability] | None = None
        self._server: asyncio.Server | None = None
        self._clients: dict[asyncio.Task[None], asyncio.StreamWriter] = {}
        self._redactions = [initial.token]
        self._scope: Token[list[SecretStr] | None]
        self.access: PushCredentialAccess

    async def __aenter__(self) -> Self:
        cap = self._capability
        validate_repository(cap.repository)
        if cap.expires_at.tzinfo is None or not _usable_token(cap.token):
            raise VcsVerificationError("capability", "invalid task push credential")
        # Keep the socket below Darwin's short sockaddr_un path limit, even with long TMPDIRs.
        self._directory = tempfile.TemporaryDirectory(prefix="af-push-", dir="/tmp")
        self.access = PushCredentialAccess(
            str(Path(self._directory.name) / "sock"),
            SecretStr("afpush_" + secrets.token_urlsafe(32)),
            cap.repository,
            cap.bot_login,
            cap.bot_user_id,
        )
        try:
            self._server = await asyncio.start_unix_server(
                self._connect, path=self.access.endpoint, limit=2048
            )
        except BaseException:
            self._directory.cleanup()
            raise
        self._scope = push_redactions.set(self._redactions)
        return self

    async def __aexit__(self, *_: object) -> None:
        assert self._server is not None
        server, self._server = self._server, None
        server.close()
        # A just-accepted handler can be cancelled before its own finally block starts.
        for writer in self._clients.values():
            writer.close()
        tasks = [*self._clients, *([self._pending] if self._pending else [])]
        for task in tasks:
            task.cancel()
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
            await server.wait_closed()
        finally:
            self._directory.cleanup()
            push_redactions.reset(self._scope)
            self._redactions.clear()

    async def current(self) -> GitHubCapability:
        """Return a usable capability, sharing an on-demand issuance across concurrent callers."""
        if self._server is None:
            raise VcsVerificationError("capability", "task credential service is closed")
        if self._capability.expires_at > utcnow() + timedelta(minutes=5):
            return self._capability
        if self._pending is None or self._pending.done():
            self._pending = asyncio.create_task(self._issue())
        return await asyncio.shield(self._pending)

    async def _issue(self) -> GitHubCapability:
        try:
            new = await self._renew()
        except Exception:  # noqa: BLE001
            # Signer/transport errors can contain sensitive validation inputs or wire payloads.
            raise VcsVerificationError(
                "capability", "task push credential renewal unavailable"
            ) from None
        if (
            self._server is None
            or new.repository != self.access.repository
            or new.bot_login != self.access.bot_login
            or new.bot_user_id != self.access.bot_user_id
            or new.expires_at.tzinfo is None
            or new.expires_at <= utcnow()
            or not _usable_token(new.token)
        ):
            raise VcsVerificationError("capability", "task push credential renewal unavailable")
        self._capability = GitHubCapability(
            new.token, new.repository, new.expires_at, new.bot_login, new.bot_user_id
        )
        self._redactions.append(new.token)
        return self._capability

    def _connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._server is None:
            writer.close()
            return
        task = asyncio.create_task(self._serve(reader, writer))
        self._clients[task] = writer
        task.add_done_callback(self._clients.pop)

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            async with asyncio.timeout(5):
                key, repo = await reader.readline(), await reader.readline()
            if (
                secrets.compare_digest(
                    key, (self.access.client_key.get_secret_value() + "\n").encode()
                )
                and repo == (self.access.repository + "\n").encode()
            ):
                cap = await self.current()
                writer.write(cap.token.get_secret_value().encode() + b"\n")
                await writer.drain()
        except (OSError, TimeoutError, ValueError, VcsVerificationError):
            pass  # Empty response is a denial; no diagnostic payload can expose secrets.
        finally:
            writer.close()
