import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from starlette.testclient import TestClient

from app.controler import access
from app.controler.http.api import create_app
from app.telemetry.metrics import Metrics
from tests.access import AccessIssuer


@pytest.fixture
def runtime():
    issuer = AccessIssuer()
    return SimpleNamespace(
        settings=issuer.settings, access=issuer.auth, issuer=issuer,
        metrics=Metrics(), startup=lambda: None, shutdown=issuer.auth.close,
        files=SimpleNamespace(read=AsyncMock(return_value=b"file")),
    )


def test_conversation_route_removed(runtime):
    app = create_app(runtime)
    schema = app.openapi()
    assert "/api/flows/{flow_id}/conversation" not in schema["paths"]
    assert "ConversationPage" not in schema["components"]["schemas"]
    assert "/api/flows/{flow_id}/activity" in schema["paths"]
    with TestClient(app) as client:
        assert client.get("/api/flows/42/conversation", headers=runtime.issuer.headers()).status_code == 404


FILE_PATH = "/api/files/" + "a" * 32


def test_file_authentication_and_response(runtime) -> None:
    with TestClient(create_app(runtime)) as client:
        assert client.get(FILE_PATH).status_code == 401
        assert client.get(FILE_PATH, headers={"Authorization": "Bearer wrong"}).status_code == 401
        runtime.files.read.assert_not_awaited()
        headers = runtime.issuer.headers()
        response = client.get(FILE_PATH, headers=headers)
        assert response.status_code == 200
        assert response.content == b"file"
        runtime.files.read.assert_awaited_once_with("a" * 32)
        assert response.headers["cache-control"] == "no-store"
        runtime.settings.access_owner_email = None
        assert client.get(FILE_PATH, headers=headers).status_code == 503


@pytest.mark.parametrize("claims,status", [
    ({"email": "other@example.com"}, 403),
    ({"email": None, "sub": "", "common_name": "service-token"}, 403),
    ({"type": "org"}, 403),
    ({"sub": ""}, 403),
    ({"exp": 0}, 401),
    ({"iat": int(time.time()) + 3600}, 401),
    ({"nbf": int(time.time()) + 3600}, 401),
    ({"iss": "https://attacker.example"}, 401),
    ({"aud": ["another-app"]}, 401),
    ({"exp": None}, 401),
])
def test_owner_access_rejects_invalid_identity_before_read(runtime, claims, status) -> None:
    with TestClient(create_app(runtime)) as client:
        response = client.get(FILE_PATH, headers=runtime.issuer.headers(**claims))
        assert response.status_code == status
        assert response.headers["cache-control"] == "no-store"
        runtime.files.read.assert_not_awaited()


@pytest.mark.parametrize("kind", ["email-header", "cookie", "hs256", "bad-signature", "large", "duplicate"])
def test_owner_access_cannot_be_spoofed(runtime, kind) -> None:
    headers: dict[str, str] | list[tuple[str, str]] = {"Cf-Access-Authenticated-User-Email": "owner@example.com"}
    if kind == "cookie":
        headers = {"Cookie": f"CF_Authorization={runtime.issuer.token()}"}
    elif kind == "hs256":
        headers = {"Cf-Access-Jwt-Assertion": jwt.encode({"email": "owner@example.com"},
                   "a" * 32, algorithm="HS256", headers={"kid": "current"})}
    elif kind == "bad-signature":
        impostor = AccessIssuer()
        impostor.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        headers = impostor.headers()
    elif kind == "large":
        headers = {"Cf-Access-Jwt-Assertion": "x" * 20000}
    elif kind == "duplicate":
        headers = list(runtime.issuer.headers().items()) * 2
    with TestClient(create_app(runtime)) as client:
        assert client.get(FILE_PATH, headers=headers).status_code == 401
        runtime.files.read.assert_not_awaited()


async def test_access_key_rotation_and_unknown_kid_requests_are_bounded(runtime, monkeypatch) -> None:
    clock = [100.0]
    monkeypatch.setattr(access, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    fetch_started, release_fetch, all_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    started = 0
    original_authenticate = runtime.access.authenticate

    async def authenticate(token):
        nonlocal started
        started += 1
        if started == 10:
            all_started.set()
        return await original_authenticate(token)

    async def respond(request):
        response = runtime.issuer.respond(request)
        fetch_started.set()
        await release_fetch.wait()
        return response

    monkeypatch.setattr(runtime.access, "authenticate", authenticate)
    await runtime.access.client.aclose()
    runtime.access.client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    app = create_app(runtime)
    app.state.runtime = runtime
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as client:
        path = FILE_PATH

        async def concurrent_queries(headers, expected_fetches):
            nonlocal started
            started = 0
            fetch_started.clear()
            release_fetch.clear()
            all_started.clear()
            requests = [asyncio.create_task(client.get(path, headers=headers)) for _ in range(10)]
            try:
                # Keep the first fetch suspended until every authentication has entered;
                # an immediate mock response would hide missing refresh serialization.
                await asyncio.wait_for(all_started.wait(), 1)
                await asyncio.wait_for(fetch_started.wait(), 1)
                assert runtime.issuer.requests == expected_fetches
            finally:
                release_fetch.set()
                responses = await asyncio.gather(*requests)
            assert all(response.status_code == 200 for response in responses)
            assert runtime.issuer.requests == expected_fetches

        owner_headers = runtime.issuer.headers()
        await concurrent_queries(owner_headers, 1)
        runtime.issuer.kid = "rotated"
        rotated_headers = runtime.issuer.headers()
        for _ in range(5):
            assert (await client.get(path, headers=rotated_headers)).status_code == 401
        assert runtime.issuer.requests == 1
        clock[0] += 61
        await concurrent_queries(rotated_headers, 2)
        assert (await client.get(path, headers=owner_headers)).status_code == 401
    await runtime.access.close()


async def test_expired_key_cache_fails_closed_during_outage(runtime, monkeypatch) -> None:
    clock = [100.0]
    monkeypatch.setattr(access, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    app = create_app(runtime)
    app.state.runtime = runtime
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as client:
        path, headers = FILE_PATH, runtime.issuer.headers()
        assert (await client.get(path, headers=headers)).status_code == 200
        runtime.issuer.status = 500
        clock[0] += 3601
        runtime.files.read.reset_mock()
        for _ in range(5):
            assert (await client.get(path, headers=headers)).status_code == 503
        assert runtime.issuer.requests == 2
        runtime.files.read.assert_not_awaited()
        runtime.issuer.status = 200
        clock[0] += 61
        assert (await client.get(path, headers=headers)).status_code == 200
    await runtime.access.close()


@pytest.mark.parametrize("status,body", [
    (500, None), (302, None), (200, b"invalid"), (200, b'{"keys": []}'),
    (200, b"x" * 65537),
    (200, b'{"keys": [{"kid": "current", "kty": "RSA", "n": "invalid", "e": "AQAB"}]}'),
])
def test_unavailable_or_malformed_access_keys_do_not_allow_queries(runtime, status, body) -> None:
    runtime.issuer.status, runtime.issuer.body = status, body
    with TestClient(create_app(runtime)) as client:
        response = client.get(FILE_PATH, headers=runtime.issuer.headers())
        assert response.status_code == 503
        assert response.headers["cache-control"] == "no-store"
        runtime.files.read.assert_not_awaited()


async def test_http_disconnect_cancels_pending_query(runtime) -> None:
    path = FILE_PATH
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def read(*args):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    runtime.files = SimpleNamespace(read=read)
    app = create_app(runtime)
    app.state.runtime = runtime

    async def receive():
        await started.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        pass

    scope = {"type": "http", "method": "GET", "scheme": "http", "path": path,
             "raw_path": path.encode(), "query_string": b"", "http_version": "1.1",
             "headers": [(b"cf-access-jwt-assertion", runtime.issuer.token().encode())], "server": ("test", 80)}
    await asyncio.wait_for(app(scope, receive, send), 2)
    assert cancelled.is_set()
    await runtime.access.close()
